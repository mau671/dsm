/**
 * @file raid.c
 * @brief Mantiene la paridad XOR de las franjas y reconstruye piezas perdidas.
 *
 * Gestiona marcos de paridad bajo demanda, deltas de writeback, solicitudes de
 * datos y la reconstrucción en un hilo separado del listener.
 */
#include "raid.h"
#include "dsm_internal.h"
#include "msi.h"
#include "sigsegv.h"

#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <sys/mman.h>

#define DSM_RAID_MAX_GATHER   (DSM_RAID_MAX_K + 1u)
#define DSM_RAID_PARITY_ATTEMPTS (DSM_RAID_MAX_K + 2u)
#define DSM_RAID_MOVE_ATTEMPTS 8u
#define DSM_RAID_REBUILD_QUEUE_CAP MAX_NODES
#define DSM_RAID_SLOT_U16_NONE UINT16_MAX

uint32_t raid_k_for_nodes(uint32_t nodes)
{
    if (nodes == 0) return 2u;
    uint32_t k = nodes - 1u;
    if (k < 2u) k = 2u;
    if (k > DSM_RAID_MAX_K) k = DSM_RAID_MAX_K;
    return k;
}

uint32_t raid_k_effective(dsm_ctx_t *ctx)
{
    if (!ctx) return 2u;
    uint32_t rk = atomic_load_explicit(&ctx->raid.k, memory_order_acquire);
    if (rk >= 2u) {
        pthread_mutex_lock(&ctx->raid.mu);
        bool has_stripes = (ctx->raid.stripes != NULL);
        pthread_mutex_unlock(&ctx->raid.mu);
        if (has_stripes) return rk;
    }
    return raid_k_for_nodes(membership_alive_count(ctx));
}

/* --- Tabla de solicitudes pendientes ------------------------------------- */

static void raid_pending_clear(raid_pending_t *p)
{
    p->req_id = 0;
    p->t0_us = 0;
    p->rx_len = 0;
    p->data_version = 0;
    p->rx_buf = NULL;
    p->rx_cap = 0;
    p->status = DSM_ST_OK;
    p->used = 0;
    p->completed = 0;
    p->consumed = 0;
    p->kind = 0;
}

/* Registra una solicitud y devuelve su indice, o -1 si la tabla esta llena.
 * Una entrada completada no se recicla hasta que su dueño la consume: el
 * que despierta despues de un cambio de ranura no debe leer el resultado de
 * otra solicitud. */
static int raid_pending_add(dsm_ctx_t *ctx, uint8_t kind,
                            uint8_t *rx_buf, uint32_t rx_cap,
                            uint32_t *out_req)
{
    dsm_raid_t *r = &ctx->raid;
    uint64_t now = mono_us();
    uint64_t max_age = (uint64_t)ctx->cfg.request_timeout_ms * 2000ULL;
    int chosen = -1;

    pthread_mutex_lock(&r->mu);
    for (uint32_t i = 0; i < DSM_RAID_PENDING_MAX; i++) {
        raid_pending_t *p = &r->pending[i];
        if (p->used && p->completed && p->consumed) {
            raid_pending_clear(p);
        } else if (p->used && !p->completed &&
                   p->kind == DSM_RAID_PENDING_ACK &&
                   now - p->t0_us > max_age) {
            /* Un acuse sin dueno en espera desde hace dos plazos: su
             * llamador ya agoto el suyo y libero por otro camino. */
            raid_pending_clear(p);
        }
    }
    for (uint32_t i = 0; i < DSM_RAID_PENDING_MAX; i++) {
        if (!r->pending[i].used) {
            chosen = (int)i;
            break;
        }
    }
    if (chosen < 0) {
        pthread_mutex_unlock(&r->mu);
        return -1;
    }

    uint32_t req = dsm_net_next_req(ctx);
    raid_pending_t *p = &r->pending[chosen];
    raid_pending_clear(p);
    p->req_id = req;
    p->t0_us = now;
    p->rx_buf = rx_buf;
    p->rx_cap = rx_cap;
    p->kind = kind;
    p->used = 1;
    pthread_mutex_unlock(&r->mu);

    if (out_req) *out_req = req;
    return chosen;
}

/* Solo cancela si la entrada sigue siendo la del emisor: una espera ya
 * resuelta puede haber liberado la ranura y otro llamador puede usarla. */
static void raid_pending_cancel(dsm_ctx_t *ctx, int idx, uint32_t req)
{
    if (idx < 0) return;
    dsm_raid_t *r = &ctx->raid;
    pthread_mutex_lock(&r->mu);
    if (r->pending[idx].used && r->pending[idx].req_id == req) {
        raid_pending_clear(&r->pending[idx]);
    }
    pthread_cond_broadcast(&r->cond);
    pthread_mutex_unlock(&r->mu);
}

/* Copia la carga de respuesta al buffer del llamador y despierta su espera. */
static void raid_pending_complete(dsm_ctx_t *ctx, uint32_t req_id, uint8_t kind,
                                  uint16_t status, uint32_t version,
                                  const uint8_t *data, uint32_t len)
{
    dsm_raid_t *r = &ctx->raid;
    pthread_mutex_lock(&r->mu);
    for (uint32_t i = 0; i < DSM_RAID_PENDING_MAX; i++) {
        raid_pending_t *p = &r->pending[i];
        if (!p->used || p->completed || p->kind != kind || p->req_id != req_id) {
            continue;
        }
        uint32_t n = (len < p->rx_cap) ? len : p->rx_cap;
        if (n > 0 && data && p->rx_buf) {
            memcpy(p->rx_buf, data, n);
        }
        p->rx_len = n;
        p->status = status;
        p->data_version = version;
        p->completed = 1;
        pthread_cond_broadcast(&r->cond);
        break;
    }
    pthread_mutex_unlock(&r->mu);
}

static int raid_pending_wait(dsm_ctx_t *ctx, int idx, uint32_t req,
                             uint32_t timeout_ms,
                             uint16_t *out_status, uint32_t *out_version)
{
    if (idx < 0) return DSM_ERR_INVALID;
    dsm_raid_t *r = &ctx->raid;

    struct timespec deadline;
    clock_gettime(CLOCK_REALTIME, &deadline);
    uint32_t secs = timeout_ms / 1000u;
    long nsecs = (long)(timeout_ms % 1000u) * 1000000L;
    deadline.tv_sec += (time_t)secs;
    deadline.tv_nsec += nsecs;
    if (deadline.tv_nsec >= 1000000000L) {
        deadline.tv_sec++;
        deadline.tv_nsec -= 1000000000L;
    }

    int rc = 0;
    pthread_mutex_lock(&r->mu);
    while (!r->pending[idx].completed && rc == 0) {
        rc = pthread_cond_timedwait(&r->cond, &r->mu, &deadline);
    }
    /* La ranura pudo reciclarse mientras se esperaba: un resultado que no
     * corresponde a esta solicitud no se consume ni se libera. */
    if (!r->pending[idx].used || r->pending[idx].req_id != req) {
        pthread_cond_broadcast(&r->cond);
        pthread_mutex_unlock(&r->mu);
        return DSM_ERR_TIMEOUT;
    }
    uint16_t status = r->pending[idx].status;
    uint32_t version = r->pending[idx].data_version;
    r->pending[idx].consumed = 1;
    raid_pending_clear(&r->pending[idx]);
    pthread_cond_broadcast(&r->cond);
    pthread_mutex_unlock(&r->mu);

    if (out_status) *out_status = status;
    if (out_version) *out_version = version;
    return (rc == 0) ? DSM_OK : DSM_ERR_TIMEOUT;
}

/* --- Utilidades de franja ------------------------------------------------ */

/* Ranura presente y no muerta: coincide con el criterio de ring_slot_live para
 * mantener coherente la ubicación de datos y paridad durante SUSPECT. */
static bool raid_slot_not_dead(dsm_ctx_t *ctx, uint32_t slot)
{
    if (!ctx || slot >= MAX_NODES) return false;
    dsm_membership_t *m = &ctx->memb;
    pthread_rwlock_rdlock(&m->rw);
    bool ok = (membership_slot_present(ctx, slot) &&
               m->nodes[slot].state != DSM_NODE_DEAD);
    pthread_rwlock_unlock(&m->rw);
    return ok;
}

static void raid_snapshot_stores(dsm_ctx_t *ctx, uint32_t include_slot,
                                 bool stores[MAX_NODES])
{
    memset(stores, 0, sizeof(bool) * MAX_NODES);
    if (!ctx) return;
    dsm_membership_t *m = &ctx->memb;
    pthread_rwlock_rdlock(&m->rw);
    for (uint32_t s = 0; s < MAX_NODES; s++) {
        if (m->nodes[s].is_client || m->nodes[s].mem_pages == 0) continue;
        bool present = membership_slot_present(ctx, s);
        if (present && m->nodes[s].state != DSM_NODE_DEAD) {
            stores[s] = true;
        } else if (s == include_slot &&
                   (m->nodes[s].state == DSM_NODE_DEAD || present)) {
            stores[s] = true;
        }
    }
    pthread_rwlock_unlock(&m->rw);
}

static uint32_t raid_pick_parity_slot(uint32_t sid, uint32_t k, uint32_t limit,
                                      const uint32_t data_slot[DSM_RAID_MAX_K],
                                      const bool stores[MAX_NODES])
{
    if (limit == 0 || limit > MAX_NODES) limit = MAX_NODES;
    for (uint32_t off = 0; off < limit; off++) {
        uint32_t slot = (sid + off) % limit;
        if (!stores[slot]) continue;
        bool used = false;
        for (uint32_t j = 0; j < k; j++) {
            if (data_slot[j] == slot) {
                used = true;
                break;
            }
        }
        if (!used) return slot;
    }
    return DSM_SLOT_NONE;
}

static bool raid_stripe_unpopulated(const stripe_rt_t *s, uint32_t k)
{
    if (s->parity_slot != DSM_SLOT_NONE) return false;
    for (uint32_t j = 0; j < k && j < DSM_RAID_MAX_K; j++) {
        if (s->data_slot[j] != DSM_SLOT_NONE) return false;
    }
    return true;
}

static void raid_fill_stripe_from_ring(const dsm_ctx_t *ctx, const dsm_ring_t *r,
                                       const bool stores[MAX_NODES], uint32_t k,
                                       stripe_rt_t *s)
{
    if (k > DSM_RAID_MAX_K) k = DSM_RAID_MAX_K;
    for (uint32_t j = 0; j < DSM_RAID_MAX_K; j++) {
        if (j < k && s->data_page[j] != DSM_PAGE_ID_NONE) {
            s->data_slot[j] = ring_home_of_in(ctx, r, s->data_page[j]);
        } else {
            s->data_page[j] = DSM_PAGE_ID_NONE;
            s->data_slot[j] = DSM_SLOT_NONE;
        }
    }
    s->k = k;
    s->parity_slot = raid_pick_parity_slot(s->stripe_id, k,
                                           ctx->cfg.max_runtime_nodes,
                                           s->data_slot, stores);
}

static void raid_stripe_refresh(dsm_ctx_t *ctx, stripe_rt_t *s)
{
    uint32_t k = raid_k_effective(ctx);
    if (k > DSM_RAID_MAX_K) k = DSM_RAID_MAX_K;

    for (uint32_t j = 0; j < DSM_RAID_MAX_K; j++) {
        if (j < k && s->data_page[j] != DSM_PAGE_ID_NONE) {
            s->data_slot[j] = ring_home_of(ctx, s->data_page[j]);
        } else {
            s->data_page[j] = DSM_PAGE_ID_NONE;
            s->data_slot[j] = DSM_SLOT_NONE;
        }
    }

    bool stores[MAX_NODES];
    raid_snapshot_stores(ctx, DSM_SLOT_NONE, stores);
    s->k = k;
    s->parity_slot = raid_pick_parity_slot(s->stripe_id, k,
                                           ctx->cfg.max_runtime_nodes,
                                           s->data_slot, stores);
}

/* La membresia se consulta siempre antes de tomar el mutex de la franja. */
static void raid_stripe_sync(dsm_ctx_t *ctx, uint32_t sid, stripe_rt_t *out)
{
    dsm_raid_t *r = &ctx->raid;
    stripe_rt_t tmp;

    pthread_mutex_lock(&r->mu);
    tmp = r->stripes[sid];
    pthread_mutex_unlock(&r->mu);

    raid_stripe_refresh(ctx, &tmp);

    pthread_mutex_lock(&r->mu);
    r->stripes[sid].k = tmp.k;
    memcpy(r->stripes[sid].data_slot, tmp.data_slot,
           sizeof(r->stripes[sid].data_slot));
    r->stripes[sid].parity_slot = tmp.parity_slot;
    /* El marco local no se descarta al cambiar el custodio: mientras su
     * version coincida sigue siendo una fuente valida para reconstruir una
     * baja. El custodio nuevo recibe su copia con STRIPE_PUT. */
    if (out) *out = r->stripes[sid];
    pthread_mutex_unlock(&r->mu);
}

static bool raid_local_page(dsm_ctx_t *ctx, uint32_t page, uint8_t *dst)
{
    if (page >= ctx->mem.npages) return false;
    if (dsm_mem_backing_load(&ctx->mem, page, dst) == DSM_OK) return true;

    dsm_mem_stripe_lock(&ctx->mem, page);
    uint8_t state = ctx->mem.local[page].state;
    bool copied = (state == DSM_PAGE_M || state == DSM_PAGE_S);
    if (copied) {
        memcpy(dst, dsm_mem_page_ptr(&ctx->mem, page), ctx->mem.page_size);
    }
    dsm_mem_stripe_unlock(&ctx->mem, page);
    return copied;
}

static void raid_send_word(dsm_ctx_t *ctx, uint32_t dst, uint16_t type,
                           uint32_t value, uint16_t status, uint32_t version,
                           uint32_t req_id, uint32_t page_id)
{
    uint8_t raw[DSM_WIRE_WORD_LEN];
    wire_word_t w = { .value = value };
    (void)dsm_pack_word(&w, raw);

    msg_header_t hdr;
    memset(&hdr, 0, sizeof(hdr));
    hdr.magic         = DSM_MAGIC;
    hdr.cluster_id    = ctx->cfg.cluster_id;
    hdr.proto_version = DSM_PROTO_VERSION;
    hdr.type          = type;
    hdr.epoch         = atomic_load(&ctx->memb.epoch);
    hdr.src_slot      = ctx->memb.self_slot;
    hdr.dst_slot      = dst;
    hdr.req_id        = req_id;
    hdr.page_id       = page_id;
    hdr.data_version  = version;
    hdr.status        = status;
    hdr.payload_len   = DSM_WIRE_WORD_LEN;
    (void)dsm_net_send(ctx, dst, &hdr, raw);
}

static void raid_reply_word(dsm_ctx_t *ctx, const dsm_msg_t *m, uint16_t type,
                            uint32_t value, uint16_t status, uint32_t version)
{
    if (!m || m->hdr.src_slot >= MAX_NODES) return;
    raid_send_word(ctx, m->hdr.src_slot, type, value, status, version,
                   m->hdr.req_id, m->hdr.page_id);
}

static void raid_invalidate_page(dsm_ctx_t *ctx, uint32_t page)
{
    if (page >= ctx->mem.npages) return;
    dsm_mem_stripe_lock(&ctx->mem, page);
    (void)dsm_mem_set_prot(&ctx->mem, page, PROT_NONE);
    ctx->mem.local[page].state = DSM_PAGE_I;
    dsm_mem_stripe_unlock(&ctx->mem, page);
    (void)dsm_mem_backing_drop(&ctx->mem, page);

    if (page < ctx->msi.cap) {
        pthread_mutex_lock(&ctx->msi.dir_mu);
        dir_entry_t *e = &ctx->msi.dir[page];
        e->state = DSM_DIR_UNCACHED;
        e->owner = DSM_SLOT_NONE;
        memset(e->copyset, 0, sizeof(e->copyset));
        pthread_mutex_unlock(&ctx->msi.dir_mu);
    }
}

static uint32_t raid_stripe_leader(dsm_ctx_t *ctx, const stripe_rt_t *s)
{
    uint32_t leader = DSM_SLOT_NONE;
    uint32_t k = (s->k <= DSM_RAID_MAX_K) ? s->k : DSM_RAID_MAX_K;

    for (uint32_t j = 0; j < k; j++) {
        uint32_t slot = s->data_slot[j];
        if (slot != DSM_SLOT_NONE && raid_slot_not_dead(ctx, slot) &&
            (leader == DSM_SLOT_NONE || slot < leader)) {
            leader = slot;
        }
    }
    if (s->parity_slot != DSM_SLOT_NONE &&
        raid_slot_not_dead(ctx, s->parity_slot) &&
        (leader == DSM_SLOT_NONE || s->parity_slot < leader)) {
        leader = s->parity_slot;
    }
    return leader;
}

static bool raid_any_marked_locked(const dsm_raid_t *r)
{
    for (uint32_t i = 0; i < (uint32_t)sizeof(r->rebuild_marked); i++) {
        if (r->rebuild_marked[i] != 0u) return true;
    }
    return false;
}

/* --- Ciclo de vida ------------------------------------------------------- */

/* Marco de paridad de una franja. El llamador debe tener r->mu tomado. El
 * marco se reserva cuando este nodo pasa a custodiar la franja o cuando llega
 * su primer delta; las franjas sin datos no consumen memoria. */
static uint8_t *raid_parity_frame_locked(dsm_raid_t *r, uint32_t sid,
                                         bool create)
{
    if (!r->parity || sid >= r->nstripes) return NULL;

    uint8_t *frame = r->parity[sid];
    if (!frame && create) {
        frame = calloc(1, r->page_size);
        if (frame) r->parity[sid] = frame;
    }
    return frame;
}

int raid_init(dsm_ctx_t *ctx)
{
    if (!ctx) return DSM_ERR_INVALID;
    dsm_raid_t *r = &ctx->raid;
    memset(r, 0, sizeof(*r));
    if (pthread_mutex_init(&r->mu, NULL) != 0) {
        return DSM_ERR_MEM;
    }
    if (pthread_cond_init(&r->cond, NULL) != 0) {
        pthread_mutex_destroy(&r->mu);
        return DSM_ERR_MEM;
    }
    if (pthread_mutex_init(&r->rebuild_mu, NULL) != 0) {
        pthread_cond_destroy(&r->cond);
        pthread_mutex_destroy(&r->mu);
        return DSM_ERR_MEM;
    }
    if (pthread_cond_init(&r->rebuild_cv, NULL) != 0) {
        pthread_mutex_destroy(&r->rebuild_mu);
        pthread_cond_destroy(&r->cond);
        pthread_mutex_destroy(&r->mu);
        return DSM_ERR_MEM;
    }
    r->rebuild_qhead = 0;
    r->rebuild_qtail = 0;
    r->rebuild_qlen = 0;

    if (!ctx->cfg.redundancy) return DSM_OK;

    uint32_t k = raid_k_for_nodes(membership_alive_count(ctx));
    uint32_t ps = (uint32_t)ctx->mem.page_size;
    uint32_t npages = ctx->mem.npages;
    if (k < 2 || k > DSM_RAID_MAX_K || ps == 0 || npages == 0) {
        DSM_LOG_WARN("Paridad: configuracion insuficiente; redundancia desactivada");
        return DSM_OK;
    }

    uint32_t nstripes = npages / k + ((npages % k) != 0 ? 1u : 0u);
    if ((size_t)nstripes > SIZE_MAX / ps) {
        DSM_LOG_WARN("Paridad: tamano de paridad fuera de rango");
        return DSM_OK;
    }

    r->stripes = calloc(nstripes, sizeof(*r->stripes));
    if (!r->stripes) {
        DSM_LOG_WARN("Paridad: sin memoria para la tabla de franjas");
        return DSM_OK;
    }
    r->parity = calloc(nstripes, sizeof(*r->parity));
    if (!r->parity) {
        free(r->stripes);
        r->stripes = NULL;
        DSM_LOG_WARN("Paridad: sin memoria para el indice de marcos de paridad");
        return DSM_OK;
    }

    r->nstripes = nstripes;
    r->page_size = ps;
    atomic_store_explicit(&r->k, k, memory_order_release);
    for (uint32_t sid = 0; sid < nstripes; sid++) {
        stripe_rt_t *s = &r->stripes[sid];
        s->stripe_id = sid;
        s->k = k;
        s->state = DSM_STRIPE_ACTIVE;
        s->parity_slot = DSM_SLOT_NONE;
        s->version = 0;
        s->rebuild_wait_slot = DSM_RAID_SLOT_U16_NONE;
        s->rebuild_dead_slot = DSM_RAID_SLOT_U16_NONE;
        for (uint32_t j = 0; j < DSM_RAID_MAX_K; j++) {
            uint32_t page = (j < k) ? (sid * k + j) : DSM_PAGE_ID_NONE;
            if (page >= npages) page = DSM_PAGE_ID_NONE;
            s->data_page[j] = page;
            /* raid_init corre antes de discovery_join: todavía no hay
             * membresía con la que repartir custodios. Resolver el home aquí
             * recorre la vista completa sin anillo construible, falla en cada
             * página y llena el log. raid_stripe_refresh resuelve custodios y
             * paridad bajo demanda, ya con la tabla de membresía vigente. */
            s->data_slot[j] = DSM_SLOT_NONE;
        }
    }
    DSM_LOG_INFO("Paridad: %u franjas de K=%u, indice de %u KiB y marcos de %u "
                 "bytes bajo demanda",
                 nstripes, k, (nstripes * (uint32_t)sizeof(uint8_t *)) / 1024u,
                 ps);
    return DSM_OK;
}

static bool raid_stripes_touched_locked(const dsm_raid_t *r)
{
    if (r->k_locked) return true;
    for (uint32_t sid = 0; sid < r->nstripes; sid++) {
        if (r->stripes[sid].version != 0u || r->parity[sid] != NULL ||
            r->stripes[sid].state != DSM_STRIPE_ACTIVE ||
            r->stripes[sid].write_in_flight != 0u ||
            r->stripes[sid].rebuild_needed != 0u) {
            return true;
        }
    }
    return false;
}

static int raid_apply_k(dsm_ctx_t *ctx, uint32_t k, bool force_lock)
{
    if (!ctx) return DSM_ERR_INVALID;
    dsm_raid_t *r = &ctx->raid;
    if (!ctx->cfg.redundancy) return DSM_OK;
    if (!r->stripes || !r->parity) return DSM_OK;
    if (k < 2u || k > DSM_RAID_MAX_K) return DSM_ERR_INVALID;

    uint32_t ps = (uint32_t)ctx->mem.page_size;
    uint32_t npages = ctx->mem.npages;
    if (ps == 0 || npages == 0) return DSM_OK;

    /* Cambiar K reasigna páginas a franjas. Solo es seguro antes de que la
     * paridad o el mapa global tengan contenido: una vez fijado, se conserva. */
    pthread_mutex_lock(&r->mu);
    if (raid_stripes_touched_locked(r)) {
        r->k_locked = true;
        pthread_mutex_unlock(&r->mu);
        return DSM_OK;
    }
    if (k == atomic_load_explicit(&r->k, memory_order_acquire)) {
        if (force_lock) r->k_locked = true;
        pthread_mutex_unlock(&r->mu);
        return DSM_OK;
    }
    pthread_mutex_unlock(&r->mu);

    uint32_t nstripes = npages / k + ((npages % k) != 0 ? 1u : 0u);
    stripe_rt_t *stripes = calloc(nstripes, sizeof(*stripes));
    if (!stripes) return DSM_ERR_MEM;
    uint8_t **parity = calloc(nstripes, sizeof(*parity));
    if (!parity) {
        free(stripes);
        return DSM_ERR_MEM;
    }

    for (uint32_t sid = 0; sid < nstripes; sid++) {
        stripe_rt_t *s = &stripes[sid];
        s->stripe_id = sid;
        s->k = k;
        s->state = DSM_STRIPE_ACTIVE;
        s->parity_slot = DSM_SLOT_NONE;
        s->rebuild_wait_slot = DSM_RAID_SLOT_U16_NONE;
        s->rebuild_dead_slot = DSM_RAID_SLOT_U16_NONE;
        for (uint32_t j = 0; j < DSM_RAID_MAX_K; j++) {
            uint32_t page = (j < k) ? (sid * k + j) : DSM_PAGE_ID_NONE;
            if (page >= npages) page = DSM_PAGE_ID_NONE;
            s->data_page[j] = page;
            s->data_slot[j] = DSM_SLOT_NONE;
        }
    }

    pthread_mutex_lock(&r->mu);
    if (raid_stripes_touched_locked(r)) {
        r->k_locked = true;
        pthread_mutex_unlock(&r->mu);
        free(parity);
        free(stripes);
        return DSM_OK;
    }

    stripe_rt_t *old_stripes = r->stripes;
    uint8_t **old_parity = r->parity;
    uint32_t old_nstripes = r->nstripes;
    r->stripes = stripes;
    r->parity = parity;
    r->nstripes = nstripes;
    atomic_store_explicit(&r->k, k, memory_order_release);
    if (force_lock) {
        r->k_locked = true;
    }
    pthread_mutex_unlock(&r->mu);

    for (uint32_t sid = 0; sid < old_nstripes; sid++) {
        free(old_parity[sid]);
    }
    free(old_parity);
    free(old_stripes);

    DSM_LOG_INFO("Paridad: K=%u para %u nodos vivos", k,
                 membership_alive_count(ctx));
    return DSM_OK;
}

int raid_reconfigure(dsm_ctx_t *ctx)
{
    if (!ctx) return DSM_ERR_INVALID;
    if (!ctx->cfg.redundancy) return DSM_OK;
    uint32_t k = raid_k_for_nodes(membership_alive_count(ctx));
    return raid_apply_k(ctx, k, false);
}

void raid_lock_k(dsm_ctx_t *ctx)
{
    if (!ctx || !ctx->cfg.redundancy) return;
    dsm_raid_t *r = &ctx->raid;
    if (!r->stripes) return;
    pthread_mutex_lock(&r->mu);
    r->k_locked = true;
    pthread_mutex_unlock(&r->mu);
}

uint32_t raid_locked_k(dsm_ctx_t *ctx)
{
    if (!ctx || !ctx->cfg.redundancy) return 0u;
    dsm_raid_t *r = &ctx->raid;
    if (!r->stripes || !r->parity) return 0u;

    uint32_t locked = 0u;
    pthread_mutex_lock(&r->mu);
    if (raid_stripes_touched_locked(r)) {
        r->k_locked = true;
        locked = atomic_load_explicit(&r->k, memory_order_acquire);
    }
    pthread_mutex_unlock(&r->mu);
    return locked;
}

int raid_adopt_k(dsm_ctx_t *ctx, uint32_t k)
{
    if (!ctx) return DSM_ERR_INVALID;
    if (!ctx->cfg.redundancy || k == 0u) return DSM_OK;
    if (k < 2u || k > DSM_RAID_MAX_K) return DSM_ERR_INVALID;
    return raid_apply_k(ctx, k, true);
}

void raid_abort_waits(dsm_ctx_t *ctx)
{
    if (!ctx) return;
    pthread_mutex_lock(&ctx->raid.mu);
    pthread_cond_broadcast(&ctx->raid.cond);
    pthread_mutex_unlock(&ctx->raid.mu);
}

void raid_shutdown(dsm_ctx_t *ctx)
{
    if (!ctx) return;
    dsm_raid_t *r = &ctx->raid;

    pthread_mutex_lock(&r->rebuild_mu);
    r->rebuild_qhead = 0;
    r->rebuild_qtail = 0;
    r->rebuild_qlen = 0;
    r->rebuild_scan_needed = false;
    memset(r->rebuild_marked, 0, sizeof(r->rebuild_marked));
    r->rebuild_pending = false;
    pthread_cond_broadcast(&r->rebuild_cv);
    pthread_t th = r->rebuild_thread;
    pthread_mutex_unlock(&r->rebuild_mu);

    pthread_mutex_lock(&r->mu);
    if (r->stripes) {
        for (uint32_t sid = 0; sid < r->nstripes; sid++) {
            if (r->stripes[sid].state == DSM_STRIPE_REBUILD) {
                r->stripes[sid].state = DSM_STRIPE_DEGRADED;
            }
        }
    }
    pthread_cond_broadcast(&r->cond);
    pthread_mutex_unlock(&r->mu);

    /* Recoge el hilo de reconstrucción si sigue activo o pendiente de join
     * para no dejar ningún hilo joinable tras el apagado. */
    if (th) {
        pthread_join(th, NULL);
        pthread_mutex_lock(&r->rebuild_mu);
        r->rebuild_thread = 0;
        pthread_mutex_unlock(&r->rebuild_mu);
    }
    pthread_cond_destroy(&r->rebuild_cv);
    pthread_mutex_destroy(&r->rebuild_mu);

    if (r->parity) {
        for (uint32_t sid = 0; sid < r->nstripes; sid++) {
            free(r->parity[sid]);
        }
    }
    free(r->parity);
    free(r->stripes);
    r->parity = NULL;
    r->stripes = NULL;
    r->nstripes = 0;
    pthread_cond_destroy(&r->cond);
    pthread_mutex_destroy(&r->mu);
}

/* --- Escritura ----------------------------------------------------------- */

int raid_on_write(dsm_ctx_t *ctx, uint32_t page,
                  const uint8_t *old_data, const uint8_t *new_data)
{
    if (!ctx || !new_data) return DSM_ERR_INVALID;
    if (!ctx->cfg.redundancy) return DSM_OK;

    uint32_t ps = (uint32_t)ctx->mem.page_size;
    if (ps == 0 || page >= ctx->mem.npages) {
        return DSM_ERR_INVALID;
    }

    dsm_raid_t *r = &ctx->raid;
    pthread_mutex_lock(&r->mu);
    if (!r->stripes || !r->parity) {
        pthread_mutex_unlock(&r->mu);
        return DSM_ERR_INVALID;
    }
    r->k_locked = true;
    uint32_t k = atomic_load_explicit(&r->k, memory_order_acquire);
    if (k < 2u || k > DSM_RAID_MAX_K) {
        pthread_mutex_unlock(&r->mu);
        return DSM_ERR_INVALID;
    }
    uint32_t sid = page / k;
    if (sid >= r->nstripes) {
        pthread_mutex_unlock(&r->mu);
        return DSM_ERR_INVALID;
    }
    /* Serializa las escrituras locales sobre la misma franja para no publicar
     * versiones adelantadas ni desordenar los deltas hacia el custodio. */
    while (r->stripes[sid].write_in_flight) {
        pthread_cond_wait(&r->cond, &r->mu);
    }
    r->stripes[sid].write_in_flight = 1u;
    uint32_t stripe_id = r->stripes[sid].stripe_id;
    pthread_mutex_unlock(&r->mu);

    uint8_t *delta = NULL;
    uint8_t *payload = NULL;
    int rc = DSM_ERR_NET;

    stripe_rt_t s;
    raid_stripe_sync(ctx, sid, &s);
    if (s.parity_slot == DSM_SLOT_NONE || s.parity_slot >= MAX_NODES ||
        !raid_slot_not_dead(ctx, s.parity_slot)) {
        DSM_LOG_WARN("Paridad: franja %u sin custodio de paridad; delta omitido", sid);
        rc = DSM_ERR_NODE_DOWN;
        goto out_unlock;
    }

    delta = malloc(ps);
    payload = malloc((size_t)DSM_PARITY_DELTA_HDR_LEN + ps);
    if (!delta || !payload) {
        rc = DSM_ERR_MEM;
        goto out_unlock;
    }
    for (uint32_t i = 0; i < ps; i++) {
        uint8_t before = old_data ? old_data[i] : 0u;
        delta[i] = (uint8_t)(before ^ new_data[i]);
    }

    parity_delta_wire_t d = { .stripe_id = stripe_id };
    size_t plen = dsm_pack_parity_delta(&d, delta, ps, payload);

    for (uint32_t attempt = 0; attempt < DSM_RAID_PARITY_ATTEMPTS; attempt++) {
        if (s.parity_slot == DSM_SLOT_NONE || s.parity_slot >= MAX_NODES ||
            !raid_slot_not_dead(ctx, s.parity_slot)) {
            rc = DSM_ERR_NODE_DOWN;
            break;
        }

        pthread_mutex_lock(&r->mu);
        uint32_t prev = r->stripes[sid].version;
        pthread_mutex_unlock(&r->mu);
        uint32_t version = prev + 1u;

        uint32_t req = 0;
        int pidx = raid_pending_add(ctx, DSM_RAID_PENDING_ACK, NULL, 0, &req);
        if (pidx < 0) {
            rc = DSM_ERR_NO_SPACE;
            break;
        }

        msg_header_t hdr;
        memset(&hdr, 0, sizeof(hdr));
        hdr.magic         = DSM_MAGIC;
        hdr.cluster_id    = ctx->cfg.cluster_id;
        hdr.proto_version = DSM_PROTO_VERSION;
        hdr.type          = MSG_PARITY_DELTA;
        hdr.epoch         = atomic_load(&ctx->memb.epoch);
        hdr.src_slot      = ctx->memb.self_slot;
        hdr.dst_slot      = s.parity_slot;
        hdr.req_id        = req;
        hdr.page_id       = page;
        hdr.data_version  = version;
        hdr.payload_len   = (uint32_t)plen;

        int sent = dsm_net_send(ctx, s.parity_slot, &hdr, payload);
        if (sent != DSM_OK) {
            raid_pending_cancel(ctx, pidx, req);
            rc = sent;
            break;
        }
        atomic_fetch_add_explicit(&ctx->ctr.parity_deltas, 1, memory_order_relaxed);
        atomic_fetch_add_explicit(&ctx->ctr.parity_bytes,
                                  (uint64_t)DSM_HDR_LEN + (uint64_t)plen,
                                  memory_order_relaxed);

        uint16_t status = DSM_ST_OK;
        uint32_t applied = 0;
        int wr = raid_pending_wait(ctx, pidx, req, ctx->cfg.request_timeout_ms,
                                   &status, &applied);
        if (wr != DSM_OK) {
            DSM_LOG_WARN("Paridad: franja %u sin acuse; se conserva la version %u",
                         sid, prev);
            rc = DSM_ERR_TIMEOUT;
            break;
        }
        if (status == DSM_ST_OK) {
            pthread_mutex_lock(&r->mu);
            if (r->stripes[sid].version < version) {
                r->stripes[sid].version = version;
            }
            pthread_mutex_unlock(&r->mu);
            rc = DSM_OK;
            break;
        }
        if (status == DSM_ST_BUSY) {
            struct timespec ts = { .tv_sec = 0, .tv_nsec = 15000000L };
            nanosleep(&ts, NULL);
            raid_stripe_sync(ctx, sid, &s);
            rc = DSM_ERR_BUSY;
            continue;
        }
        if (status == DSM_ST_NOT_HOME) {
            uint32_t old_parity_slot = s.parity_slot;
            raid_stripe_sync(ctx, sid, &s);
            if (s.parity_slot != old_parity_slot &&
                s.parity_slot != DSM_SLOT_NONE &&
                raid_slot_not_dead(ctx, s.parity_slot)) {
                rc = DSM_ERR_NET;
                continue;
            }
            DSM_LOG_WARN("Paridad: acuse de paridad de la franja %u rechazado (estado %u)",
                         sid, status);
            rc = DSM_ERR_PROTO;
            break;
        }
        if (status != DSM_ST_BAD_STATE) {
            DSM_LOG_WARN("Paridad: acuse de paridad de la franja %u rechazado (estado %u)",
                         sid, status);
            rc = DSM_ERR_PROTO;
            break;
        }

        /* Un custodio con version menor a la que este nodo confirmo tiene un
         * marco atrasado: reenviar con su version haria aplicar el delta
         * sobre un contenido equivocado, asi que el delta se abandona y la
         * franja queda sin paridad hasta su reconstruccion. */
        if (applied < prev) {
            DSM_LOG_WARN("Paridad: custodio de la franja %u con version %u "
                         "ante una confirmada %u; delta omitido",
                         sid, applied, prev);
            rc = DSM_ERR_PROTO;
            break;
        }

        pthread_mutex_lock(&r->mu);
        r->stripes[sid].version = applied;
        pthread_mutex_unlock(&r->mu);
        if (attempt + 1u < DSM_RAID_PARITY_ATTEMPTS) {
            DSM_LOG_WARN("Paridad: franja %u con version obsoleta; reenvio con version %u",
                         sid, applied + 1u);
        }
    }

    if (rc != DSM_OK) {
        DSM_LOG_WARN("Paridad: no se pudo actualizar la paridad de la franja %u "
                     "en el slot %u", sid, s.parity_slot);
    }

out_unlock:
    pthread_mutex_lock(&r->mu);
    r->stripes[sid].write_in_flight = 0u;
    pthread_cond_broadcast(&r->cond);
    pthread_mutex_unlock(&r->mu);

    free(delta);
    free(payload);
    return rc;
}

/* --- Manejadores --------------------------------------------------------- */

static bool raid_start_rebuild_thread_locked(dsm_ctx_t *ctx);

void raid_on_parity_delta(dsm_ctx_t *ctx, const dsm_msg_t *m)
{
    if (!ctx || !m || !m->payload) return;
    uint32_t ps = ctx->raid.page_size;
    if (ps == 0 || m->hdr.payload_len != DSM_PARITY_DELTA_WIRE_LEN(ps)) return;

    uint8_t *delta = malloc(ps);
    if (!delta) return;
    parity_delta_wire_t d;
    dsm_unpack_parity_delta(m->payload, ps, &d, delta);

    uint32_t sid = d.stripe_id;
    uint16_t status = DSM_ST_OK;
    uint32_t version = 0;

    dsm_raid_t *r = &ctx->raid;
    pthread_mutex_lock(&r->mu);
    if (!r->stripes || !r->parity || sid >= r->nstripes) {
        pthread_mutex_unlock(&r->mu);
        status = DSM_ST_NOT_HOME;
    } else {
        r->k_locked = true;
        pthread_mutex_unlock(&r->mu);

        stripe_rt_t s;
        raid_stripe_sync(ctx, sid, &s);
        if (s.parity_slot != ctx->memb.self_slot) {
            status = DSM_ST_NOT_HOME;
        } else {
            bool full_install = (m->hdr.flags & DSM_FLAG_HAS_DATA) != 0;
            pthread_mutex_lock(&r->mu);
            stripe_rt_t *live = &r->stripes[sid];
            uint32_t expected = live->version + 1u;
            version = live->version;

            if (live->state == DSM_STRIPE_INSTALL) {
                /* Durante INSTALL solo el marco completo enviado por el lider
                 * puede activar la franja; deltas incrementales concurrentes
                 * se posponen para no corromper el marco cero inicial. */
                if (!full_install) {
                    status = DSM_ST_BUSY;
                } else if (m->hdr.data_version != expected) {
                    status = DSM_ST_BAD_STATE;
                    DSM_LOG_WARN("Paridad: instalacion de franja %u con version %u, esperada %u",
                                 sid, m->hdr.data_version, expected);
                } else {
                    uint8_t *frame = raid_parity_frame_locked(r, sid, true);
                    if (!frame) {
                        status = DSM_ST_NO_SPACE;
                    } else {
                        memcpy(frame, delta, ps);
                        live->parity_frame_valid = 1u;
                        live->version = expected;
                        live->state = DSM_STRIPE_ACTIVE;
                        version = expected;
                    }
                }
            } else if (full_install) {
                status = DSM_ST_BAD_STATE;
            } else if (live->state == DSM_STRIPE_REBUILD) {
                status = DSM_ST_BUSY;
            } else {
                bool frame_usable = live->parity_frame_valid || live->version == 0u;
                if (!frame_usable) {
                    status = DSM_ST_NOT_HOME;
                    DSM_LOG_WARN("Paridad: delta de la franja %u sobre un marco "
                                 "sin instalar", sid);
                } else if (m->hdr.data_version != expected) {
                    status = DSM_ST_BAD_STATE;
                    DSM_LOG_WARN("Paridad: delta de la franja %u con version %u, esperada %u",
                                 sid, m->hdr.data_version, expected);
                } else {
                    uint8_t *frame = raid_parity_frame_locked(r, sid, true);
                    if (!frame) {
                        status = DSM_ST_NO_SPACE;
                    } else {
                        for (uint32_t i = 0; i < ps; i++) {
                            frame[i] = (uint8_t)(frame[i] ^ delta[i]);
                        }
                        live->parity_frame_valid = 1u;
                        live->version = expected;
                        version = expected;
                    }
                }
            }
            pthread_mutex_unlock(&r->mu);
        }
    }

    raid_reply_word(ctx, m, MSG_PARITY_ACK, sid, status, version);
    free(delta);
}

void raid_on_parity_ack(dsm_ctx_t *ctx, const dsm_msg_t *m)
{
    if (!ctx || !m || !m->payload ||
        m->hdr.payload_len != DSM_WIRE_WORD_LEN) return;

    wire_word_t w;
    dsm_unpack_word(m->payload, &w);
    uint64_t now = mono_us();
    uint64_t elapsed = 0;
    bool matched = false;

    pthread_mutex_lock(&ctx->raid.mu);
    for (uint32_t i = 0; i < DSM_RAID_PENDING_MAX; i++) {
        raid_pending_t *p = &ctx->raid.pending[i];
        if (!p->used || p->completed || p->kind != DSM_RAID_PENDING_ACK ||
            p->req_id != m->hdr.req_id) {
            continue;
        }
        elapsed = now - p->t0_us;
        p->status = m->hdr.status;
        p->data_version = m->hdr.data_version;
        p->completed = 1;
        matched = true;
        pthread_cond_broadcast(&ctx->raid.cond);
        break;
    }
    pthread_mutex_unlock(&ctx->raid.mu);

    if (matched) {
        atomic_fetch_add_explicit(&ctx->ctr.parity_latency_us, elapsed,
                                  memory_order_relaxed);
    }
    if (m->hdr.status != DSM_ST_OK) {
        DSM_LOG_WARN("Paridad: acuse de paridad de la franja %u rechazado (estado %u)",
                     w.value, m->hdr.status);
    }
}

void raid_on_stripe_read(dsm_ctx_t *ctx, const dsm_msg_t *m)
{
    if (!ctx || !m || !m->payload ||
        m->hdr.payload_len != DSM_STRIPE_READ_WIRE_LEN) return;

    uint32_t ps = ctx->raid.page_size;
    if (ps == 0) return;

    stripe_read_wire_t req;
    dsm_unpack_stripe_read(m->payload, &req);

    uint8_t *buf = malloc((size_t)ps * 2u);
    if (!buf) return;
    uint8_t *wire = buf + ps;
    memset(buf, 0, (size_t)ps * 2u);

    uint16_t status = DSM_ST_OK;
    uint32_t resp_version = 0;
    dsm_raid_t *r = &ctx->raid;

    pthread_mutex_lock(&r->mu);
    if (!r->stripes || req.stripe_id >= r->nstripes) {
        pthread_mutex_unlock(&r->mu);
        status = DSM_ST_NOT_HOME;
    } else if (req.kind == DSM_STRIPE_READ_PARITY) {
        stripe_rt_t *s = &r->stripes[req.stripe_id];
        uint8_t *frame = raid_parity_frame_locked(r, req.stripe_id, false);
        resp_version = s->version;
        if (s->parity_frame_valid && frame) {
            memcpy(buf, frame, ps);
        } else if (s->version != 0u || s->state == DSM_STRIPE_INSTALL) {
            status = DSM_ST_NO_SPACE;
        }
        pthread_mutex_unlock(&r->mu);
    } else {
        resp_version = r->stripes[req.stripe_id].version;
        pthread_mutex_unlock(&r->mu);
        if (m->hdr.page_id >= ctx->mem.npages) {
            status = DSM_ST_NOT_HOME;
        } else if (!raid_local_page(ctx, m->hdr.page_id, buf)) {
            if (ring_home_of(ctx, m->hdr.page_id) != ctx->memb.self_slot) {
                status = DSM_ST_NOT_HOME;
            }
            /* Una página superviviente nunca tocada en su home es lógicamente
             * ceros; buf ya está inicializado a cero. */
        }
    }

    (void)dsm_pack_stripe_data(buf, wire, ps);

    msg_header_t hdr;
    memset(&hdr, 0, sizeof(hdr));
    hdr.magic         = DSM_MAGIC;
    hdr.cluster_id    = ctx->cfg.cluster_id;
    hdr.proto_version = DSM_PROTO_VERSION;
    hdr.type          = MSG_STRIPE_DATA;
    hdr.epoch         = atomic_load(&ctx->memb.epoch);
    hdr.src_slot      = ctx->memb.self_slot;
    hdr.dst_slot      = m->hdr.src_slot;
    hdr.req_id        = m->hdr.req_id;
    hdr.page_id       = m->hdr.page_id;
    hdr.data_version  = resp_version;
    hdr.flags         = DSM_FLAG_HAS_DATA;
    hdr.status        = status;
    hdr.payload_len   = ps;
    (void)dsm_net_send(ctx, m->hdr.src_slot, &hdr, wire);

    free(buf);
}

void raid_on_stripe_data(dsm_ctx_t *ctx, const dsm_msg_t *m)
{
    if (!ctx || !m || !m->payload) return;
    uint32_t ps = ctx->raid.page_size;
    if (ps == 0 || m->hdr.payload_len != ps) return;

    raid_pending_complete(ctx, m->hdr.req_id, DSM_RAID_PENDING_DATA,
                          m->hdr.status, m->hdr.data_version,
                          m->payload, m->hdr.payload_len);
}

void raid_on_stripe_put(dsm_ctx_t *ctx, const dsm_msg_t *m)
{
    if (!ctx || !m || !m->payload ||
        m->hdr.payload_len != DSM_STRIPE_WIRE_LEN) return;

    stripe_wire_t sw;
    dsm_unpack_stripe(m->payload, &sw);

    uint16_t status = DSM_ST_OK;
    dsm_raid_t *r = &ctx->raid;
    if (sw.k < 2u || sw.k > DSM_RAID_MAX_K) {
        status = DSM_ST_BAD_STATE;
    } else if (sw.parity_slot != ctx->memb.self_slot) {
        status = DSM_ST_NOT_HOME;
    } else {
        pthread_mutex_lock(&r->mu);
        if (!r->stripes || !r->parity || sw.stripe_id >= r->nstripes) {
            status = DSM_ST_BAD_STATE;
        } else {
            r->k_locked = true;
            stripe_rt_t *s = &r->stripes[sw.stripe_id];
            uint8_t *frame = raid_parity_frame_locked(r, sw.stripe_id, true);
            if (!frame) {
                status = DSM_ST_NO_SPACE;
            } else {
                s->k = sw.k;
                memcpy(s->data_page, sw.data_page, sizeof(s->data_page));
                memcpy(s->data_slot, sw.data_slot, sizeof(s->data_slot));
                s->parity_slot = sw.parity_slot;
                s->version = m->hdr.data_version;
                /* El marco de paridad llega despues, como delta completo: hasta
                 * confirmarlo la franja no esta operativa y su respaldo local parte
                 * de ceros para que el delta la reconstruya tal cual. */
                memset(frame, 0, r->page_size);
                s->parity_frame_valid = 0u;
                s->state = DSM_STRIPE_INSTALL;
            }
        }
        pthread_mutex_unlock(&r->mu);
    }

    raid_reply_word(ctx, m, MSG_STRIPE_PUT_ACK, sw.stripe_id, status,
                    m->hdr.data_version);
}

void raid_on_stripe_put_ack(dsm_ctx_t *ctx, const dsm_msg_t *m)
{
    if (!ctx || !m || !m->payload ||
        m->hdr.payload_len != DSM_WIRE_WORD_LEN) return;
    wire_word_t w;
    dsm_unpack_word(m->payload, &w);
    raid_pending_complete(ctx, m->hdr.req_id, DSM_RAID_PENDING_PUT,
                          m->hdr.status, m->hdr.data_version, NULL, 0);
}

void raid_on_state_report(dsm_ctx_t *ctx, const dsm_msg_t *m)
{
    if (!ctx || !m || !m->payload ||
        m->hdr.payload_len != DSM_WIRE_WORD_LEN) return;
    wire_word_t w;
    dsm_unpack_word(m->payload, &w);

    dsm_raid_t *r = &ctx->raid;
    bool wake_rebuild = false;
    bool warned = false;

    pthread_mutex_lock(&r->mu);
    if (r->stripes && w.value < r->nstripes) {
        if ((m->hdr.flags & DSM_FLAG_WANT_DATA) != 0) {
            r->k_locked = true;
            stripe_rt_t *s = &r->stripes[w.value];
            if (s->version <= m->hdr.data_version &&
                (!s->parity_frame_valid || s->state != DSM_STRIPE_ACTIVE)) {
                s->rebuild_needed = 1u;
                wake_rebuild = true;
            }
        } else if (r->stripes[w.value].state == DSM_STRIPE_ACTIVE) {
            r->stripes[w.value].state = DSM_STRIPE_DEGRADED;
            warned = true;
        }
    }
    pthread_mutex_unlock(&r->mu);

    if (wake_rebuild) {
        pthread_mutex_lock(&r->rebuild_mu);
        r->rebuild_scan_needed = true;
        r->rebuild_pending = true;
        if (!r->rebuild_active) {
            (void)raid_start_rebuild_thread_locked(ctx);
        }
        pthread_mutex_unlock(&r->rebuild_mu);
    }
    if (warned) {
        DSM_LOG_WARN("Paridad: franja %u degradada por caida notificada", w.value);
    }
}

static void raid_wake_stripe_pages(dsm_ctx_t *ctx, const stripe_rt_t *s, uint32_t k)
{
    if (!ctx || !s) return;
    if (k > DSM_RAID_MAX_K) k = DSM_RAID_MAX_K;
    for (uint32_t j = 0; j < k; j++) {
        if (s->data_page[j] != DSM_PAGE_ID_NONE) {
            msi_page_wake(ctx, s->data_page[j]);
        }
    }
}

void raid_on_dir_done(dsm_ctx_t *ctx, const dsm_msg_t *m)
{
    if (!ctx || !m || !m->payload ||
        m->hdr.payload_len != DSM_WIRE_WORD_LEN) return;
    wire_word_t w;
    dsm_unpack_word(m->payload, &w);

    dsm_raid_t *r = &ctx->raid;
    uint8_t target_state = (m->hdr.status == DSM_ST_OK)
                               ? DSM_STRIPE_ACTIVE
                               : DSM_STRIPE_DEGRADED;

    if (w.value == UINT32_MAX) {
        pthread_mutex_lock(&r->mu);
        if (r->stripes) {
            for (uint32_t sid = 0; sid < r->nstripes; sid++) {
                stripe_rt_t *s = &r->stripes[sid];
                if (s->state == DSM_STRIPE_REBUILD &&
                    (uint32_t)s->rebuild_wait_slot == m->hdr.src_slot &&
                    (uint32_t)s->rebuild_dead_slot == m->hdr.page_id) {
                    s->state = target_state;
                    s->rebuild_wait_slot = DSM_RAID_SLOT_U16_NONE;
                    s->rebuild_dead_slot = DSM_RAID_SLOT_U16_NONE;
                }
            }
            pthread_cond_broadcast(&r->cond);
        }
        pthread_mutex_unlock(&r->mu);
        return;
    }

    stripe_rt_t snap;
    bool valid = false;
    pthread_mutex_lock(&r->mu);
    if (r->stripes && w.value < r->nstripes) {
        stripe_rt_t *s = &r->stripes[w.value];
        s->state = target_state;
        s->rebuild_wait_slot = DSM_RAID_SLOT_U16_NONE;
        s->rebuild_dead_slot = DSM_RAID_SLOT_U16_NONE;
        if (m->hdr.status == DSM_ST_OK && m->hdr.data_version > s->version) {
            s->version = m->hdr.data_version;
        }
        snap = *s;
        valid = true;
        pthread_cond_broadcast(&r->cond);
    }
    pthread_mutex_unlock(&r->mu);

    if (!valid) return;
    uint32_t k = raid_k_effective(ctx);
    raid_wake_stripe_pages(ctx, &snap, k);
    if (m->hdr.page_id != DSM_PAGE_ID_NONE) {
        msi_page_wake(ctx, m->hdr.page_id);
    }
}

/* --- Reconstruccion ------------------------------------------------------ */

static bool raid_send_stripe_read(dsm_ctx_t *ctx, uint32_t dst, uint32_t sid,
                                  uint32_t page, uint8_t kind, uint32_t version,
                                  uint8_t *buf, int *pidx, uint32_t *req)
{
    uint8_t raw[DSM_STRIPE_READ_WIRE_LEN];
    stripe_read_wire_t sr = { .stripe_id = sid, .kind = (uint8_t)kind };
    memset(sr.reserved, 0, sizeof(sr.reserved));
    (void)dsm_pack_stripe_read(&sr, raw);

    *pidx = raid_pending_add(ctx, DSM_RAID_PENDING_DATA, buf,
                             ctx->raid.page_size, req);
    if (*pidx < 0) return false;

    msg_header_t hdr;
    memset(&hdr, 0, sizeof(hdr));
    hdr.magic         = DSM_MAGIC;
    hdr.cluster_id    = ctx->cfg.cluster_id;
    hdr.proto_version = DSM_PROTO_VERSION;
    hdr.type          = MSG_STRIPE_READ;
    hdr.epoch         = atomic_load(&ctx->memb.epoch);
    hdr.src_slot      = ctx->memb.self_slot;
    hdr.dst_slot      = dst;
    hdr.req_id        = *req;
    hdr.page_id       = page;
    hdr.data_version  = version;
    hdr.payload_len   = DSM_STRIPE_READ_WIRE_LEN;
    if (dsm_net_send(ctx, dst, &hdr, raw) != DSM_OK) {
        raid_pending_cancel(ctx, *pidx, *req);
        *pidx = -1;
        return false;
    }
    return true;
}

/* Instala la descripcion de la franja en el nuevo custodio de paridad y le
 * entrega el marco completo como un delta con la siguiente version. */
static bool raid_install_parity(dsm_ctx_t *ctx, uint32_t sid, uint32_t dst,
                                const stripe_rt_t *s, const uint8_t *frame,
                                uint32_t version)
{
    stripe_wire_t sw;
    memset(&sw, 0, sizeof(sw));
    sw.stripe_id = sid;
    sw.k = (uint8_t)s->k;
    sw.parity_slot = dst;
    memcpy(sw.data_page, s->data_page, sizeof(sw.data_page));
    memcpy(sw.data_slot, s->data_slot, sizeof(sw.data_slot));

    uint8_t raw[DSM_STRIPE_WIRE_LEN];
    (void)dsm_pack_stripe(&sw, raw);

    uint32_t req = 0;
    int pidx = raid_pending_add(ctx, DSM_RAID_PENDING_PUT, NULL, 0, &req);
    if (pidx < 0) return false;

    msg_header_t hdr;
    memset(&hdr, 0, sizeof(hdr));
    hdr.magic         = DSM_MAGIC;
    hdr.cluster_id    = ctx->cfg.cluster_id;
    hdr.proto_version = DSM_PROTO_VERSION;
    hdr.type          = MSG_STRIPE_PUT;
    hdr.epoch         = atomic_load(&ctx->memb.epoch);
    hdr.src_slot      = ctx->memb.self_slot;
    hdr.dst_slot      = dst;
    hdr.req_id        = req;
    hdr.page_id       = s->data_page[0];
    hdr.data_version  = version;
    hdr.payload_len   = DSM_STRIPE_WIRE_LEN;
    if (dsm_net_send(ctx, dst, &hdr, raw) != DSM_OK) {
        raid_pending_cancel(ctx, pidx, req);
        return false;
    }

    uint16_t status = DSM_ST_OK;
    int wr = raid_pending_wait(ctx, pidx, req, ctx->cfg.request_timeout_ms,
                               &status, NULL);
    if (wr != DSM_OK || status != DSM_ST_OK) return false;

    uint32_t ps = ctx->raid.page_size;
    uint8_t *payload = malloc((size_t)DSM_PARITY_DELTA_HDR_LEN + ps);
    if (!payload) return false;
    parity_delta_wire_t d = { .stripe_id = sid };
    size_t plen = dsm_pack_parity_delta(&d, frame, ps, payload);

    uint32_t dreq = 0;
    int didx = raid_pending_add(ctx, DSM_RAID_PENDING_ACK, NULL, 0, &dreq);
    if (didx < 0) {
        free(payload);
        return false;
    }

    memset(&hdr, 0, sizeof(hdr));
    hdr.magic         = DSM_MAGIC;
    hdr.cluster_id    = ctx->cfg.cluster_id;
    hdr.proto_version = DSM_PROTO_VERSION;
    hdr.type          = MSG_PARITY_DELTA;
    hdr.epoch         = atomic_load(&ctx->memb.epoch);
    hdr.src_slot      = ctx->memb.self_slot;
    hdr.dst_slot      = dst;
    hdr.req_id        = dreq;
    hdr.page_id       = s->data_page[0];
    hdr.data_version  = version + 1u;
    hdr.flags         = DSM_FLAG_HAS_DATA;
    hdr.payload_len   = (uint32_t)plen;
    int rc = dsm_net_send(ctx, dst, &hdr, payload);
    free(payload);
    if (rc != DSM_OK) {
        raid_pending_cancel(ctx, didx, dreq);
        return false;
    }

    /* La paridad solo cuenta como instalada cuando el custodio acuso el
     * delta completo: sin ese acuse no se publica la franja como valida. */
    uint16_t delta_status = DSM_ST_OK;
    int dwr = raid_pending_wait(ctx, didx, dreq, ctx->cfg.request_timeout_ms,
                                &delta_status, NULL);
    return dwr == DSM_OK && delta_status == DSM_ST_OK;
}

static bool raid_deliver_page(dsm_ctx_t *ctx, uint32_t page, uint32_t home,
                              const uint8_t *data, uint32_t sid,
                              uint32_t version, bool send_done)
{
    uint32_t ps = ctx->raid.page_size;
    if (home == ctx->memb.self_slot) {
        if (dsm_mem_backing_store(&ctx->mem, page, data) != DSM_OK) {
            DSM_LOG_WARN("Paridad: sin marco para instalar la pagina %u", page);
            return false;
        }
        dsm_mem_stripe_lock(&ctx->mem, page);
        dsm_mem_install_page(&ctx->mem, page, data);
        (void)dsm_mem_set_prot(&ctx->mem, page, PROT_READ);
        ctx->mem.local[page].state = DSM_PAGE_S;
        dsm_mem_stripe_unlock(&ctx->mem, page);
    } else {
        uint8_t *wire = malloc(ps);
        if (!wire) return false;
        size_t n = dsm_pack_page_move(data, wire, ps);
        uint16_t status = DSM_ST_OK;
        uint32_t rx_len = 0;
        int rc = DSM_ERR_NET;
        for (uint32_t attempt = 0; attempt < DSM_RAID_MOVE_ATTEMPTS; attempt++) {
            if (attempt > 0) {
                struct timespec ts = { .tv_sec = 0, .tv_nsec = 50000000L };
                nanosleep(&ts, NULL);
            }
            status = DSM_ST_OK;
            rx_len = 0;
            rc = dsm_net_rpc(ctx, home, MSG_PAGE_MOVE, page, 0,
                             DSM_ACCESS_READ, DSM_FLAG_HAS_DATA,
                             wire, (uint32_t)n, &status, NULL, &rx_len);
            if (rc == DSM_OK && status == DSM_ST_OK) break;
            if (status != DSM_ST_NOT_HOME && status != DSM_ST_BUSY) break;
            if (!raid_slot_not_dead(ctx, home)) break;
        }
        free(wire);
        if (rc != DSM_OK || status != DSM_ST_OK) {
            DSM_LOG_WARN("Paridad: traslado de la pagina %u al slot %u fallo (%d/%u)",
                         page, home, rc, status);
            return false;
        }
    }

    if (page < ctx->msi.cap) {
        pthread_mutex_lock(&ctx->msi.dir_mu);
        dir_entry_t *e = &ctx->msi.dir[page];
        ctx->msi.home_map[page] = home;
        e->version++;
        e->state = DSM_DIR_SHARED;
        e->owner = DSM_SLOT_NONE;
        memset(e->copyset, 0, sizeof(e->copyset));
        if (home < MAX_NODES) {
            e->copyset[home / 8u] |= (uint8_t)(1u << (home % 8u));
        }
        pthread_mutex_unlock(&ctx->msi.dir_mu);
    }
    if (send_done && home != ctx->memb.self_slot) {
        raid_send_word(ctx, home, MSG_DIR_DONE, sid, DSM_ST_OK, version, 0, page);
    }
    msi_page_wake(ctx, page);
    return true;
}

/* XOR de todas las piezas reunidas. Con perdida de un dato, las piezas son
 * la paridad y los k-1 datos supervivientes, de modo que el resultado es el
 * dato perdido. Con perdida de la paridad, son los k datos. */
void raid_xor_rebuild(const uint8_t **parts, uint32_t n, uint32_t ps,
                      uint8_t *out)
{
    memset(out, 0, ps);
    for (uint32_t i = 0; i < n; i++) {
        for (uint32_t b = 0; b < ps; b++) {
            out[b] = (uint8_t)(out[b] ^ parts[i][b]);
        }
    }
}

static void raid_rebuild_stripe_core(dsm_ctx_t *ctx, uint32_t sid,
                                     const stripe_rt_t *old_s,
                                     const stripe_rt_t *s,
                                     uint32_t dead_slot, bool parity_loss,
                                     uint32_t lost)
{
    uint32_t ps = ctx->raid.page_size;
    uint32_t k = (s->k <= DSM_RAID_MAX_K) ? s->k : DSM_RAID_MAX_K;

    uint8_t *gather = calloc(DSM_RAID_MAX_GATHER, ps);
    int pidx[DSM_RAID_MAX_GATHER];
    uint32_t reqs[DSM_RAID_MAX_GATHER];
    uint32_t pages[DSM_RAID_MAX_GATHER];
    uint32_t srcs[DSM_RAID_MAX_GATHER];
    uint32_t alt_srcs[DSM_RAID_MAX_GATHER];
    uint8_t kinds[DSM_RAID_MAX_GATHER];
    uint32_t ngather = 0;
    bool sent = (gather != NULL);

    for (uint32_t j = 0; j < k && sent; j++) {
        if (!parity_loss && j == lost) continue;
        if (old_s->data_page[j] == DSM_PAGE_ID_NONE) continue;

        pidx[ngather] = -1;
        reqs[ngather] = 0;
        srcs[ngather] = old_s->data_slot[j];
        alt_srcs[ngather] = s->data_slot[j];
        if (srcs[ngather] == DSM_SLOT_NONE) {
            srcs[ngather] = s->data_slot[j];
        }
        pages[ngather] = old_s->data_page[j];
        kinds[ngather] = (uint8_t)DSM_STRIPE_READ_DATA;
        if (srcs[ngather] == DSM_SLOT_NONE ||
            srcs[ngather] == dead_slot ||
            !raid_slot_not_dead(ctx, srcs[ngather]) ||
            !raid_send_stripe_read(ctx, srcs[ngather], sid,
                                   pages[ngather], kinds[ngather],
                                   old_s->version,
                                   gather + (size_t)ngather * ps,
                                   &pidx[ngather], &reqs[ngather])) {
            sent = false;
            break;
        }
        ngather++;
    }

    if (sent && !parity_loss) {
        if (old_s->parity_slot == ctx->memb.self_slot) {
            pthread_mutex_lock(&ctx->raid.mu);
            uint8_t *frame = raid_parity_frame_locked(&ctx->raid, sid, false);
            if (old_s->parity_frame_valid && frame) {
                memcpy(gather + (size_t)ngather * ps, frame, ps);
                pidx[ngather] = -1;
                reqs[ngather] = 0;
                srcs[ngather] = ctx->memb.self_slot;
                alt_srcs[ngather] = DSM_SLOT_NONE;
                pages[ngather] = old_s->data_page[0];
                kinds[ngather] = (uint8_t)DSM_STRIPE_READ_PARITY;
                ngather++;
            } else if (old_s->version == 0u) {
                pidx[ngather] = -1;
                reqs[ngather] = 0;
                srcs[ngather] = ctx->memb.self_slot;
                alt_srcs[ngather] = DSM_SLOT_NONE;
                pages[ngather] = old_s->data_page[0];
                kinds[ngather] = (uint8_t)DSM_STRIPE_READ_PARITY;
                ngather++;
            } else {
                sent = false;
            }
            pthread_mutex_unlock(&ctx->raid.mu);
        } else {
            pidx[ngather] = -1;
            reqs[ngather] = 0;
            srcs[ngather] = old_s->parity_slot;
            alt_srcs[ngather] = DSM_SLOT_NONE;
            pages[ngather] = old_s->data_page[0];
            kinds[ngather] = (uint8_t)DSM_STRIPE_READ_PARITY;
            if (srcs[ngather] == DSM_SLOT_NONE ||
                srcs[ngather] == dead_slot ||
                !raid_slot_not_dead(ctx, srcs[ngather]) ||
                !raid_send_stripe_read(ctx, srcs[ngather], sid,
                                       pages[ngather], kinds[ngather],
                                       old_s->version,
                                       gather + (size_t)ngather * ps,
                                       &pidx[ngather], &reqs[ngather])) {
                sent = false;
            } else {
                ngather++;
            }
        }
    }

    uint32_t max_version = old_s->version;
    bool have = (sent && ngather > 0);
    bool page_delivered = false;
    bool parity_migrated = (!parity_loss && s->parity_slot != old_s->parity_slot);
    if (have) {
        for (uint32_t i = 0; i < ngather; i++) {
            if (pidx[i] < 0) continue;
            uint16_t status = DSM_ST_OK;
            uint32_t rx_version = 0;
            int wr = raid_pending_wait(ctx, pidx[i], reqs[i],
                                       ctx->cfg.request_timeout_ms,
                                       &status, &rx_version);
            if (wr == DSM_OK && status == DSM_ST_NOT_HOME &&
                kinds[i] == DSM_STRIPE_READ_DATA &&
                alt_srcs[i] != DSM_SLOT_NONE &&
                alt_srcs[i] != srcs[i] &&
                alt_srcs[i] != dead_slot &&
                raid_slot_not_dead(ctx, alt_srcs[i])) {
                int apidx = -1;
                uint32_t areq = 0;
                if (raid_send_stripe_read(ctx, alt_srcs[i], sid,
                                          pages[i], kinds[i],
                                          old_s->version,
                                          gather + (size_t)i * ps,
                                          &apidx, &areq)) {
                    wr = raid_pending_wait(ctx, apidx, areq,
                                           ctx->cfg.request_timeout_ms,
                                           &status, &rx_version);
                    if (wr != DSM_OK) {
                        raid_pending_cancel(ctx, apidx, areq);
                    }
                }
            }
            if (wr != DSM_OK || status != DSM_ST_OK) {
                have = false;
                break;
            }
            if (kinds[i] == DSM_STRIPE_READ_PARITY) {
                if (old_s->version != 0u && rx_version != old_s->version) {
                    DSM_LOG_WARN("Paridad: franja %u, paridad del slot %u con version %u "
                                 "en lugar de %u; descartada",
                                 sid, srcs[i], rx_version, old_s->version);
                    have = false;
                    break;
                }
            } else if (parity_loss) {
                if (rx_version > max_version) {
                    max_version = rx_version;
                }
            } else if (rx_version > old_s->version) {
                DSM_LOG_WARN("Paridad: franja %u, dato del slot %u con version %u "
                             "mayor que paridad %u; descartado",
                             sid, srcs[i], rx_version, old_s->version);
                have = false;
                break;
            }
        }
    }

    if (have) {
        uint8_t *xor = malloc(ps);
        if (xor) {
            const uint8_t *parts[DSM_RAID_MAX_GATHER];
            for (uint32_t i = 0; i < ngather; i++) {
                parts[i] = gather + (size_t)i * ps;
            }
            raid_xor_rebuild(parts, ngather, ps, xor);
            if (parity_loss) {
                if (s->parity_slot == ctx->memb.self_slot) {
                    /* El lider es el nuevo custodio: el marco reconstruido se
                     * instala directo en el respaldo local. */
                    pthread_mutex_lock(&ctx->raid.mu);
                    uint8_t *frame = raid_parity_frame_locked(&ctx->raid,
                                                              sid, true);
                    if (frame) {
                        memcpy(frame, xor, ps);
                        ctx->raid.stripes[sid].parity_frame_valid = 1u;
                    } else {
                        have = false;
                    }
                    pthread_mutex_unlock(&ctx->raid.mu);
                } else {
                    have = raid_install_parity(ctx, sid, s->parity_slot,
                                               s, xor, max_version);
                }
            } else {
                uint32_t delivered_ver =
                    (parity_migrated && s->parity_slot != DSM_SLOT_NONE)
                        ? (old_s->version + 1u)
                        : old_s->version;
                uint32_t page = old_s->data_page[lost];
                if (page != DSM_PAGE_ID_NONE) {
                    have = raid_deliver_page(ctx, page, s->data_slot[lost],
                                             xor, sid, delivered_ver,
                                             !parity_migrated);
                    page_delivered = have;
                } else {
                    page_delivered = true;
                }
                if (have && parity_migrated) {
                    if (s->parity_slot != DSM_SLOT_NONE) {
                        uint8_t *pcopy = calloc(1, ps);
                        if (!pcopy) {
                            have = false;
                        } else {
                            pthread_mutex_lock(&ctx->raid.mu);
                            uint8_t *frame = raid_parity_frame_locked(
                                &ctx->raid, sid, false);
                            if (old_s->parity_frame_valid && frame) {
                                memcpy(pcopy, frame, ps);
                            } else if (old_s->version != 0u) {
                                have = false;
                            }
                            pthread_mutex_unlock(&ctx->raid.mu);
                            if (have) {
                                have = raid_install_parity(
                                    ctx, sid, s->parity_slot, s, pcopy,
                                    old_s->version);
                            }
                            free(pcopy);
                        }
                    }
                    if (have) {
                        pthread_mutex_lock(&ctx->raid.mu);
                        ctx->raid.stripes[sid].parity_frame_valid = 0u;
                        pthread_mutex_unlock(&ctx->raid.mu);
                    }
                }
            }
            free(xor);
        } else {
            have = false;
        }
    }

    for (uint32_t i = 0; i < ngather; i++) {
        if (pidx[i] >= 0) raid_pending_cancel(ctx, pidx[i], reqs[i]);
    }
    free(gather);

    if (!have) {
        if (!parity_loss && !page_delivered &&
            old_s->data_page[lost] != DSM_PAGE_ID_NONE) {
            raid_invalidate_page(ctx, old_s->data_page[lost]);
        }
        if (!parity_loss && lost < k &&
            s->data_slot[lost] != DSM_SLOT_NONE &&
            s->data_slot[lost] != ctx->memb.self_slot &&
            raid_slot_not_dead(ctx, s->data_slot[lost])) {
            raid_send_word(ctx, s->data_slot[lost], MSG_DIR_DONE, sid,
                           page_delivered ? DSM_ST_OK : DSM_ST_BAD_STATE,
                           old_s->version, 0, old_s->data_page[lost]);
        }
        DSM_LOG_WARN("Paridad: franja %u irrecuperable tras la baja del slot %u",
                     sid, dead_slot);
        pthread_mutex_lock(&ctx->raid.mu);
        ctx->raid.stripes[sid].state = DSM_STRIPE_DEGRADED;
        ctx->raid.stripes[sid].rebuild_wait_slot = DSM_RAID_SLOT_U16_NONE;
        ctx->raid.stripes[sid].rebuild_dead_slot = DSM_RAID_SLOT_U16_NONE;
        if (parity_loss || parity_migrated) {
            ctx->raid.stripes[sid].parity_frame_valid = 0u;
        }
        pthread_cond_broadcast(&ctx->raid.cond);
        pthread_mutex_unlock(&ctx->raid.mu);
        raid_wake_stripe_pages(ctx, old_s, k);
        return;
    }

    atomic_fetch_add_explicit(&ctx->ctr.stripe_rebuilds, 1,
                              memory_order_relaxed);
    uint32_t new_ver = max_version;
    if (parity_loss) {
        new_ver = max_version + 1u;
    } else if (parity_migrated && s->parity_slot != DSM_SLOT_NONE) {
        new_ver = old_s->version + 1u;
    }

    pthread_mutex_lock(&ctx->raid.mu);
    ctx->raid.stripes[sid].state = (s->parity_slot != DSM_SLOT_NONE)
                                       ? DSM_STRIPE_ACTIVE
                                       : DSM_STRIPE_DEGRADED;
    ctx->raid.stripes[sid].rebuild_wait_slot = DSM_RAID_SLOT_U16_NONE;
    ctx->raid.stripes[sid].rebuild_dead_slot = DSM_RAID_SLOT_U16_NONE;
    if (parity_loss) {
        ctx->raid.stripes[sid].parity_frame_valid =
            (s->parity_slot == ctx->memb.self_slot) ? 1u : 0u;
    }
    if (ctx->raid.stripes[sid].version < new_ver) {
        ctx->raid.stripes[sid].version = new_ver;
    }
    pthread_cond_broadcast(&ctx->raid.cond);
    pthread_mutex_unlock(&ctx->raid.mu);

    if (s->parity_slot != DSM_SLOT_NONE && (parity_loss || parity_migrated)) {
        for (uint32_t j = 0; j < k; j++) {
            uint32_t peer = s->data_slot[j];
            if (peer != DSM_SLOT_NONE && peer != ctx->memb.self_slot &&
                raid_slot_not_dead(ctx, peer)) {
                raid_send_word(ctx, peer, MSG_DIR_DONE, sid, DSM_ST_OK,
                               new_ver, 0, s->data_page[j]);
            }
        }
    }
    raid_wake_stripe_pages(ctx, s, k);
}

static void raid_notify_peers_state(dsm_ctx_t *ctx, const stripe_rt_t *s,
                                    uint32_t sid, uint32_t k)
{
    for (uint32_t j = 0; j < k; j++) {
        uint32_t peer = s->data_slot[j];
        if (peer != DSM_SLOT_NONE && peer != ctx->memb.self_slot &&
            raid_slot_not_dead(ctx, peer)) {
            raid_send_word(ctx, peer, MSG_STATE_REPORT, sid,
                           DSM_ST_OK, s->version, 0, s->data_page[j]);
        }
    }
    if (s->parity_slot != DSM_SLOT_NONE &&
        s->parity_slot != ctx->memb.self_slot &&
        raid_slot_not_dead(ctx, s->parity_slot)) {
        raid_send_word(ctx, s->parity_slot, MSG_STATE_REPORT, sid,
                       DSM_ST_OK, s->version, 0, s->data_page[0]);
    }
}

/* Reconstruccion completa de las franjas afectadas. Se ejecuta en un hilo
 * propio: el hilo listener que recibe la baja debe seguir aceptando las
 * respuestas STRIPE_DATA que esta funcion espera. */
static void raid_rebuild_run(dsm_ctx_t *ctx, uint32_t slot)
{
    if (!ctx || slot >= MAX_NODES) return;

    dsm_raid_t *r = &ctx->raid;
    pthread_mutex_lock(&r->mu);
    if (!r->stripes) {
        pthread_mutex_unlock(&r->mu);
        return;
    }
    uint32_t ps = r->page_size;
    uint32_t nstripes = r->nstripes;
    uint32_t k = atomic_load_explicit(&r->k, memory_order_acquire);
    pthread_mutex_unlock(&r->mu);

    if (ps == 0 || k < 2u || k > DSM_RAID_MAX_K) return;

    dsm_ring_t pre_ring;
    memset(&pre_ring, 0, sizeof(pre_ring));
    (void)ring_build_with_slot(ctx, &pre_ring, slot);
    bool pre_stores[MAX_NODES];
    raid_snapshot_stores(ctx, slot, pre_stores);

    for (uint32_t sid = 0; sid < nstripes; sid++) {
        stripe_rt_t old_s;
        pthread_mutex_lock(&r->mu);
        if (!r->stripes || sid >= r->nstripes) {
            pthread_mutex_unlock(&r->mu);
            break;
        }
        old_s = r->stripes[sid];
        bool has_frame = (r->parity && r->parity[sid] != NULL);
        pthread_mutex_unlock(&r->mu);

        if (raid_stripe_unpopulated(&old_s, k) && pre_ring.built) {
            raid_fill_stripe_from_ring(ctx, &pre_ring, pre_stores, k, &old_s);
        }

        bool affected = (old_s.parity_slot == slot ||
                         (uint32_t)old_s.rebuild_wait_slot == slot);
        uint32_t lost = DSM_RAID_MAX_K;
        for (uint32_t j = 0; j < k; j++) {
            if (old_s.data_slot[j] == slot) {
                affected = true;
                lost = j;
                break;
            }
        }
        if (!affected) continue;

        /* Se recalculan los custodios despues de la baja. Toda consulta a
         * membresia ocurre antes de tomar el mutex de la franja. */
        stripe_rt_t s;
        raid_stripe_sync(ctx, sid, &s);

        bool parity_loss = (lost == DSM_RAID_MAX_K);
        bool old_parity_alive = (old_s.parity_slot != DSM_SLOT_NONE &&
                                 old_s.parity_slot != slot &&
                                 raid_slot_not_dead(ctx, old_s.parity_slot));
        uint32_t leader = (!parity_loss && old_parity_alive)
                              ? old_s.parity_slot
                              : raid_stripe_leader(ctx, &s);
        if (leader != ctx->memb.self_slot) {
            bool awaiting_rebuild = (!parity_loss && old_parity_alive &&
                                     lost < k &&
                                     s.data_slot[lost] == ctx->memb.self_slot);
            if (!awaiting_rebuild) {
                if (parity_loss && old_s.version > 0u &&
                    leader != DSM_SLOT_NONE) {
                    /* Un nodo escritor comunica al lider elegido que la franja
                     * contiene datos escritos aunque el lider no la haya escrito. */
                    msg_header_t hdr;
                    memset(&hdr, 0, sizeof(hdr));
                    hdr.magic         = DSM_MAGIC;
                    hdr.cluster_id    = ctx->cfg.cluster_id;
                    hdr.proto_version = DSM_PROTO_VERSION;
                    hdr.type          = MSG_STATE_REPORT;
                    hdr.epoch         = atomic_load(&ctx->memb.epoch);
                    hdr.src_slot      = ctx->memb.self_slot;
                    hdr.dst_slot      = leader;
                    hdr.page_id       = slot;
                    hdr.data_version  = old_s.version;
                    hdr.flags         = DSM_FLAG_WANT_DATA;
                    hdr.payload_len   = DSM_WIRE_WORD_LEN;
                    uint8_t raw[DSM_WIRE_WORD_LEN];
                    wire_word_t w = { .value = sid };
                    (void)dsm_pack_word(&w, raw);
                    (void)dsm_net_send(ctx, leader, &hdr, raw);
                }
                pthread_mutex_lock(&r->mu);
                if (r->stripes[sid].state != DSM_STRIPE_ACTIVE ||
                    r->stripes[sid].version <= old_s.version) {
                    r->stripes[sid].state = DSM_STRIPE_DEGRADED;
                    r->stripes[sid].rebuild_wait_slot = DSM_RAID_SLOT_U16_NONE;
                    r->stripes[sid].rebuild_dead_slot = DSM_RAID_SLOT_U16_NONE;
                }
                pthread_cond_broadcast(&r->cond);
                pthread_mutex_unlock(&r->mu);
                raid_wake_stripe_pages(ctx, &old_s, k);
            } else if (s.parity_slot == DSM_SLOT_NONE) {
                pthread_mutex_lock(&r->mu);
                if (r->stripes[sid].state == DSM_STRIPE_ACTIVE) {
                    r->stripes[sid].state = DSM_STRIPE_DEGRADED;
                }
                pthread_mutex_unlock(&r->mu);
            }
            continue;
        }

        /* Franjas nunca escritas localmente no requieren reconstruccion de red;
         * en perdida de paridad, si otro escritor reporta datos, se reencola. */
        if (old_s.version == 0u && !has_frame &&
            !(!parity_loss && !old_parity_alive) &&
            !(parity_loss && s.parity_slot == DSM_SLOT_NONE)) {
            pthread_mutex_lock(&r->mu);
            bool need = (r->stripes[sid].rebuild_needed != 0u);
            r->stripes[sid].rebuild_needed = 0u;
            if (!need) {
                r->stripes[sid].state = (s.parity_slot != DSM_SLOT_NONE)
                                            ? DSM_STRIPE_ACTIVE
                                            : DSM_STRIPE_DEGRADED;
                r->stripes[sid].rebuild_wait_slot = DSM_RAID_SLOT_U16_NONE;
                r->stripes[sid].rebuild_dead_slot = DSM_RAID_SLOT_U16_NONE;
                pthread_cond_broadcast(&r->cond);
            }
            pthread_mutex_unlock(&r->mu);
            if (!need) {
                raid_wake_stripe_pages(ctx, &s, k);
                continue;
            }
        }

        pthread_mutex_lock(&r->mu);
        r->stripes[sid].state = DSM_STRIPE_REBUILD;
        r->stripes[sid].rebuild_needed = 0u;
        pthread_mutex_unlock(&r->mu);

        raid_notify_peers_state(ctx, &s, sid, k);

        if (!parity_loss && !old_parity_alive) {
            DSM_LOG_WARN("Paridad: franja %u sin paridad ni copia del nodo caido", sid);
            if (old_s.data_page[lost] != DSM_PAGE_ID_NONE) {
                raid_invalidate_page(ctx, old_s.data_page[lost]);
            }
            if (lost < k && s.data_slot[lost] != DSM_SLOT_NONE &&
                s.data_slot[lost] != ctx->memb.self_slot &&
                raid_slot_not_dead(ctx, s.data_slot[lost])) {
                raid_send_word(ctx, s.data_slot[lost], MSG_DIR_DONE, sid,
                               DSM_ST_BAD_STATE, old_s.version, 0,
                               old_s.data_page[lost]);
            }
            pthread_mutex_lock(&r->mu);
            r->stripes[sid].state = DSM_STRIPE_DEGRADED;
            r->stripes[sid].rebuild_wait_slot = DSM_RAID_SLOT_U16_NONE;
            r->stripes[sid].rebuild_dead_slot = DSM_RAID_SLOT_U16_NONE;
            pthread_cond_broadcast(&r->cond);
            pthread_mutex_unlock(&r->mu);
            raid_wake_stripe_pages(ctx, &old_s, k);
            continue;
        }
        if (parity_loss && s.parity_slot == DSM_SLOT_NONE) {
            pthread_mutex_lock(&r->mu);
            r->stripes[sid].state = DSM_STRIPE_DEGRADED;
            r->stripes[sid].rebuild_wait_slot = DSM_RAID_SLOT_U16_NONE;
            r->stripes[sid].rebuild_dead_slot = DSM_RAID_SLOT_U16_NONE;
            pthread_cond_broadcast(&r->cond);
            pthread_mutex_unlock(&r->mu);
            raid_wake_stripe_pages(ctx, &old_s, k);
            continue;
        }

        raid_rebuild_stripe_core(ctx, sid, &old_s, &s, slot, parity_loss, lost);
    }

    ring_free(&pre_ring);

    /* Avisa a los pares vivos que este nodo concluyo las reconstrucciones de
     * 'slot' para liberar franjas virgenes que permanecian en REBUILD. */
    bool stores[MAX_NODES];
    raid_snapshot_stores(ctx, DSM_SLOT_NONE, stores);
    for (uint32_t peer = 0; peer < MAX_NODES; peer++) {
        if (peer == ctx->memb.self_slot || !stores[peer]) continue;
        raid_send_word(ctx, peer, MSG_DIR_DONE, UINT32_MAX, DSM_ST_OK, 0, 0, slot);
    }
}

static void raid_rebuild_marked_stripes(dsm_ctx_t *ctx)
{
    if (!ctx) return;
    dsm_raid_t *r = &ctx->raid;

    pthread_mutex_lock(&r->mu);
    if (!r->stripes) {
        pthread_mutex_unlock(&r->mu);
        return;
    }
    uint32_t ps = r->page_size;
    uint32_t nstripes = r->nstripes;
    uint32_t k = atomic_load_explicit(&r->k, memory_order_acquire);
    pthread_mutex_unlock(&r->mu);

    if (ps == 0 || k < 2u || k > DSM_RAID_MAX_K) return;

    for (uint32_t sid = 0; sid < nstripes; sid++) {
        stripe_rt_t old_s;
        pthread_mutex_lock(&r->mu);
        if (!r->stripes || sid >= r->nstripes) {
            pthread_mutex_unlock(&r->mu);
            break;
        }
        if (r->stripes[sid].rebuild_needed == 0u) {
            pthread_mutex_unlock(&r->mu);
            continue;
        }
        r->stripes[sid].rebuild_needed = 0u;
        old_s = r->stripes[sid];
        pthread_mutex_unlock(&r->mu);

        stripe_rt_t s;
        raid_stripe_sync(ctx, sid, &s);
        if (s.parity_slot == DSM_SLOT_NONE) {
            pthread_mutex_lock(&r->mu);
            r->stripes[sid].state = DSM_STRIPE_DEGRADED;
            pthread_cond_broadcast(&r->cond);
            pthread_mutex_unlock(&r->mu);
            raid_wake_stripe_pages(ctx, &s, k);
            continue;
        }
        if (raid_stripe_leader(ctx, &s) != ctx->memb.self_slot) continue;

        pthread_mutex_lock(&r->mu);
        r->stripes[sid].state = DSM_STRIPE_REBUILD;
        pthread_mutex_unlock(&r->mu);

        raid_notify_peers_state(ctx, &s, sid, k);
        raid_rebuild_stripe_core(ctx, sid, &old_s, &s, DSM_SLOT_NONE, true,
                                 DSM_RAID_MAX_K);
    }
}

static bool raid_rebuild_enqueue(dsm_raid_t *r, uint32_t slot)
{
    for (uint32_t i = 0; i < r->rebuild_qlen; i++) {
        uint32_t idx = (r->rebuild_qhead + i) % DSM_RAID_REBUILD_QUEUE_CAP;
        if (r->rebuild_queue[idx] == slot) return false;
    }
    if (r->rebuild_qlen >= DSM_RAID_REBUILD_QUEUE_CAP) {
        DSM_LOG_WARN("Paridad: cola de reconstruccion llena; baja del slot %u omitida",
                     slot);
        return false;
    }
    r->rebuild_queue[r->rebuild_qtail] = slot;
    r->rebuild_qtail = (r->rebuild_qtail + 1u) % DSM_RAID_REBUILD_QUEUE_CAP;
    r->rebuild_qlen++;
    return true;
}

static void *raid_rebuild_thread(void *arg)
{
    dsm_ctx_t *ctx = (dsm_ctx_t *)arg;
    dsm_raid_t *r = &ctx->raid;

    for (;;) {
        pthread_mutex_lock(&r->rebuild_mu);
        if (r->rebuild_qlen == 0 && !r->rebuild_scan_needed) {
            r->rebuild_active = false;
            r->rebuild_pending = raid_any_marked_locked(r);
            pthread_cond_broadcast(&r->rebuild_cv);
            pthread_mutex_unlock(&r->rebuild_mu);
            break;
        }
        if (r->rebuild_qlen > 0) {
            uint32_t slot = r->rebuild_queue[r->rebuild_qhead];
            r->rebuild_qhead = (r->rebuild_qhead + 1u) % DSM_RAID_REBUILD_QUEUE_CAP;
            r->rebuild_qlen--;
            r->rebuild_pending = (r->rebuild_qlen > 0) ||
                                 r->rebuild_scan_needed ||
                                 raid_any_marked_locked(r);
            pthread_mutex_unlock(&r->rebuild_mu);

            raid_rebuild_run(ctx, slot);
        } else {
            r->rebuild_scan_needed = false;
            r->rebuild_pending = raid_any_marked_locked(r);
            pthread_mutex_unlock(&r->rebuild_mu);

            raid_rebuild_marked_stripes(ctx);
        }
    }
    return NULL;
}

/* El llamador debe mantener r->rebuild_mu tomado. */
static bool raid_start_rebuild_thread_locked(dsm_ctx_t *ctx)
{
    dsm_raid_t *r = &ctx->raid;
    if (r->rebuild_thread) {
        pthread_join(r->rebuild_thread, NULL);
        r->rebuild_thread = 0;
    }
    r->rebuild_active = true;
    r->rebuild_pending = true;
    int rc = pthread_create(&r->rebuild_thread, NULL, raid_rebuild_thread, ctx);
    if (rc != 0) {
        r->rebuild_thread = 0;
        r->rebuild_active = false;
        DSM_LOG_WARN("Paridad: no se pudo iniciar el hilo de reconstruccion (%d)", rc);
        return false;
    }
    return true;
}

void raid_mark_rebuilding(dsm_ctx_t *ctx, uint32_t slot)
{
    if (!ctx || slot >= MAX_NODES || !ctx->cfg.redundancy) return;

    dsm_raid_t *r = &ctx->raid;
    pthread_mutex_lock(&r->mu);
    if (!r->stripes) {
        pthread_mutex_unlock(&r->mu);
        return;
    }
    uint32_t k = atomic_load_explicit(&r->k, memory_order_acquire);
    pthread_mutex_unlock(&r->mu);

    if (k < 2u) k = 2u;
    if (k > DSM_RAID_MAX_K) k = DSM_RAID_MAX_K;

    pthread_mutex_lock(&r->rebuild_mu);
    r->rebuild_marked[slot / 8u] |= (uint8_t)(1u << (slot % 8u));
    r->rebuild_pending = true;
    pthread_mutex_unlock(&r->rebuild_mu);

    dsm_ring_t pre_ring;
    memset(&pre_ring, 0, sizeof(pre_ring));
    (void)ring_build_with_slot(ctx, &pre_ring, slot);
    bool pre_stores[MAX_NODES];
    raid_snapshot_stores(ctx, slot, pre_stores);

    pthread_mutex_lock(&r->mu);
    for (uint32_t sid = 0; sid < r->nstripes; sid++) {
        stripe_rt_t *s = &r->stripes[sid];
        stripe_rt_t pre_s = *s;
        bool was_unpopulated = raid_stripe_unpopulated(s, k);
        if (was_unpopulated && pre_ring.built) {
            raid_fill_stripe_from_ring(ctx, &pre_ring, pre_stores, k, &pre_s);
        }

        bool affected = (pre_s.parity_slot == slot);
        bool parity_loss = true;
        for (uint32_t j = 0; j < k; j++) {
            if (pre_s.data_slot[j] == slot) {
                affected = true;
                parity_loss = false;
                break;
            }
        }
        if (affected) {
            if (was_unpopulated && pre_ring.built) {
                s->k = pre_s.k;
                memcpy(s->data_slot, pre_s.data_slot, sizeof(s->data_slot));
                s->parity_slot = pre_s.parity_slot;
            }
            s->state = DSM_STRIPE_REBUILD;
            s->rebuild_dead_slot = (uint16_t)slot;
            if (!parity_loss && pre_s.parity_slot != DSM_SLOT_NONE &&
                pre_s.parity_slot != slot) {
                s->rebuild_wait_slot = (uint16_t)pre_s.parity_slot;
            } else {
                s->rebuild_wait_slot = DSM_RAID_SLOT_U16_NONE;
            }
        }
    }
    pthread_mutex_unlock(&r->mu);

    ring_free(&pre_ring);
}

bool raid_page_rebuilding(dsm_ctx_t *ctx, uint32_t page)
{
    if (!ctx || !ctx->cfg.redundancy) return false;

    dsm_raid_t *r = &ctx->raid;
    pthread_mutex_lock(&r->mu);
    if (!r->stripes) {
        pthread_mutex_unlock(&r->mu);
        return false;
    }
    uint32_t k = atomic_load_explicit(&r->k, memory_order_acquire);
    if (k < 2u) k = 2u;
    uint32_t sid = page / k;
    bool stripe_rebuilding = (sid < r->nstripes &&
                              r->stripes[sid].state == DSM_STRIPE_REBUILD);
    pthread_mutex_unlock(&r->mu);
    return stripe_rebuilding;
}

int raid_wait_page_ready(dsm_ctx_t *ctx, uint32_t page, uint32_t timeout_ms)
{
    if (!ctx || !ctx->cfg.redundancy) return DSM_OK;

    dsm_raid_t *r = &ctx->raid;
    uint32_t ms = timeout_ms ? timeout_ms : 10000u;
    struct timespec deadline;
    clock_gettime(CLOCK_REALTIME, &deadline);
    deadline.tv_sec  += (time_t)(ms / 1000u);
    deadline.tv_nsec += (long)(ms % 1000u) * 1000000L;
    if (deadline.tv_nsec >= 1000000000L) {
        deadline.tv_sec++;
        deadline.tv_nsec -= 1000000000L;
    }

    int rc = DSM_OK;
    pthread_mutex_lock(&r->mu);
    if (r->stripes) {
        uint32_t k = atomic_load_explicit(&r->k, memory_order_acquire);
        if (k < 2u) k = 2u;
        uint32_t sid = page / k;
        while (sid < r->nstripes &&
               r->stripes[sid].state == DSM_STRIPE_REBUILD &&
               atomic_load(&ctx->running)) {
            int wr = pthread_cond_timedwait(&r->cond, &r->mu, &deadline);
            if (wr == ETIMEDOUT) {
                rc = DSM_ERR_TIMEOUT;
                break;
            }
            if (wr != 0 && wr != EINTR) {
                rc = DSM_ERR_NET;
                break;
            }
        }
    }
    pthread_mutex_unlock(&r->mu);
    return rc;
}

void raid_on_node_down(dsm_ctx_t *ctx, uint32_t slot)
{
    if (!ctx || slot >= MAX_NODES || !ctx->cfg.redundancy) return;

    dsm_raid_t *r = &ctx->raid;
    pthread_mutex_lock(&r->mu);
    bool has_stripes = (r->stripes != NULL);
    pthread_mutex_unlock(&r->mu);
    if (!has_stripes) return;

    pthread_mutex_lock(&r->rebuild_mu);
    r->rebuild_marked[slot / 8u] &= (uint8_t)~(1u << (slot % 8u));
    bool added = raid_rebuild_enqueue(r, slot);
    if (!added || r->rebuild_active) {
        r->rebuild_pending = (r->rebuild_qlen > 0) ||
                             r->rebuild_scan_needed ||
                             raid_any_marked_locked(r) ||
                             r->rebuild_active;
        pthread_mutex_unlock(&r->rebuild_mu);
        return;
    }
    if (!raid_start_rebuild_thread_locked(ctx)) {
        r->rebuild_qtail = (r->rebuild_qtail + DSM_RAID_REBUILD_QUEUE_CAP - 1u) %
                           DSM_RAID_REBUILD_QUEUE_CAP;
        r->rebuild_qlen--;
        r->rebuild_pending = (r->rebuild_qlen > 0) ||
                             r->rebuild_scan_needed ||
                             raid_any_marked_locked(r);
        pthread_cond_broadcast(&r->rebuild_cv);
        pthread_mutex_unlock(&r->rebuild_mu);

        pthread_mutex_lock(&r->mu);
        if (r->stripes) {
            for (uint32_t sid = 0; sid < r->nstripes; sid++) {
                if (r->stripes[sid].state == DSM_STRIPE_REBUILD &&
                    (uint32_t)r->stripes[sid].rebuild_dead_slot == slot) {
                    r->stripes[sid].state = DSM_STRIPE_DEGRADED;
                    r->stripes[sid].rebuild_wait_slot = DSM_RAID_SLOT_U16_NONE;
                    r->stripes[sid].rebuild_dead_slot = DSM_RAID_SLOT_U16_NONE;
                }
            }
            pthread_cond_broadcast(&r->cond);
        }
        pthread_mutex_unlock(&r->mu);
        return;
    }
    pthread_mutex_unlock(&r->rebuild_mu);
}
