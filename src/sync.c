/**
 * @file sync.c
 * @brief Implementa cerrojos y barreras distribuidos con custodio determinista.
 *
 * Registra esperas por solicitud, confirma concesiones y reconstruye el estado
 * de cerrojos cuando cambia la membresía.
 */
#include "sync.h"
#include "dsm_internal.h"
#include "ring.h"
#include "log.h"

#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <arpa/inet.h>

/*
 * Cerrojos y barreras distribuidas con custodio determinista.
 *
 * El custodio de un cerrojo o de una barrera es el nodo que el anillo de
 * dispersion asigna a su identificador, el mismo calculo que usan todos los
 * nodos con la misma membresia. El custodio mantiene el dueno y la cola de
 * espera de cada cerrojo; los demas nodos le piden la concesion y esperan la
 * respuesta.
 *
 * Cada espera de la aplicacion usa un semaforo propio. Los cerrojos remotos
 * reutilizan la tabla de peticiones en vuelo de net.c: MSG_LOCK_GRANT y
 * MSG_NACK son mensajes de respuesta y el hilo listener completa la peticion
 * desde pending_complete. Las barreras y las concesiones locales usan la tabla
 * dsm_sync_pending_t de este modulo, que despierta el manejador del mensaje
 * MSG_BARRIER_GO o la propia concesion local.
 *
 * El mutex del directorio solo cubre el acceso a indices, contadores y colas:
 * nunca se retiene durante un envio ni durante una espera de red. La propiedad
 * de un cerrojo se registra por hilo, de modo que dos hilos del mismo nodo
 * compiten igual que dos nodos distintos.
 */

/* Dominio separado para el custodio de barreras: evita que un cerrojo y una
 * barrera con el mismo identificador compartan nodo custodio. */
#define SYNC_BARRIER_DOMAIN UINT32_C(0x9E3779B9)

/* Plazo para recoger los informes de estado tras una baja. Es corto porque
 * los nodos responden al MIGRATE sin esperar a nada; solo cubre pérdidas. */
#define SYNC_MIGRATE_COLLECT_MS 1000u

static void sync_migrate_finalize(dsm_ctx_t *ctx);

void sync_migrate_tick(dsm_ctx_t *ctx)
{
    if (!ctx) return;

    pthread_mutex_lock(&ctx->sync.mu);
    bool due = ctx->sync.migrate_active && !ctx->sync.migrate_tick_queued &&
               mono_ms() >= ctx->sync.migrate_deadline_ms;
    if (due) ctx->sync.migrate_tick_queued = 1;
    pthread_mutex_unlock(&ctx->sync.mu);
    if (!due) return;

    /* El hilo de latidos no debe esperar a la red: el cierre de la migración
     * y sus concesiones corren en un worker, igual que la baja que la originó. */
    dsm_msg_t msg;
    memset(&msg, 0, sizeof(msg));
    msg.hdr.magic         = DSM_MAGIC;
    msg.hdr.cluster_id    = ctx->cfg.cluster_id;
    msg.hdr.proto_version = DSM_PROTO_VERSION;
    msg.hdr.type          = MSG_LOCK_MIGRATE;
    msg.hdr.flags         = DSM_FLAG_PROBE;
    msg.hdr.src_slot      = ctx->memb.self_slot;
    msg.hdr.dst_slot      = ctx->memb.self_slot;

    if (worker_enqueue(ctx, &msg, NULL) != DSM_OK) {
        pthread_mutex_lock(&ctx->sync.mu);
        ctx->sync.migrate_tick_queued = 0;
        pthread_mutex_unlock(&ctx->sync.mu);
    }
}

/* --- Utilidades de tiempo y de la tabla de peticiones --- */

static uint32_t sync_new_req(dsm_ctx_t *ctx)
{
    return (uint32_t)atomic_fetch_add(&ctx->net.req_counter, 1) + 1u;
}

static void sync_deadline(struct timespec *ts, uint32_t ms)
{
    clock_gettime(CLOCK_REALTIME, ts);
    ts->tv_sec  += (time_t)(ms / 1000u);
    ts->tv_nsec += (long)(ms % 1000u) * 1000000L;
    if (ts->tv_nsec >= 1000000000L) {
        ts->tv_sec++;
        ts->tv_nsec -= 1000000000L;
    }
}

static uint32_t sync_timeout_ms(dsm_ctx_t *ctx)
{
    return ctx->cfg.lock_timeout_ms ? ctx->cfg.lock_timeout_ms : 10000u;
}

bool sync_epoch_stale(const dsm_ctx_t *ctx, uint64_t epoch)
{
    dsm_sync_t *s = (dsm_sync_t *)&ctx->sync;
    pthread_mutex_lock(&s->mu);
    bool stale = epoch < s->migrate_epoch;
    pthread_mutex_unlock(&s->mu);
    return stale;
}

/* La migración puede adelantarse al broadcast de NODE_DOWN. Marcar la ranura
 * aquí hace que ring_home_of calcule el nuevo custodio con la misma membresía
 * en todos los nodos, sin depender del orden de llegada de los mensajes. */
static void sync_mark_dead(dsm_ctx_t *ctx, uint32_t slot)
{
    if (slot >= MAX_NODES || slot == ctx->memb.self_slot) return;

    pthread_rwlock_wrlock(&ctx->memb.rw);
    if ((ctx->memb.present[slot / 8u] & (uint8_t)(1u << (slot % 8u))) != 0) {
        ctx->memb.nodes[slot].state = DSM_NODE_DEAD;
        ctx->memb.present[slot / 8u] &= (uint8_t)~(1u << (slot % 8u));
    }
    pthread_rwlock_unlock(&ctx->memb.rw);
}

static uint32_t sync_barrier_seen_get_locked(const dsm_ctx_t *ctx, uint32_t id)
{
    uint32_t h = (id * UINT32_C(2654435761)) % DSM_BARRIER_SLOTS;
    for (uint32_t i = 0; i < DSM_BARRIER_SLOTS; i++) {
        const dsm_barrier_seen_t *s =
            &ctx->sync.barrier_seen[(h + i) % DSM_BARRIER_SLOTS];
        if (s->used && s->barrier_id == id) return s->last_gen;
        if (!s->used) break;
    }
    return 0;
}

static void sync_barrier_seen_set_locked(dsm_ctx_t *ctx, uint32_t id,
                                         uint32_t gen)
{
    uint32_t h = (id * UINT32_C(2654435761)) % DSM_BARRIER_SLOTS;
    dsm_barrier_seen_t *free_slot = NULL;
    for (uint32_t i = 0; i < DSM_BARRIER_SLOTS; i++) {
        dsm_barrier_seen_t *s =
            &ctx->sync.barrier_seen[(h + i) % DSM_BARRIER_SLOTS];
        if (s->used && s->barrier_id == id) {
            if (gen > s->last_gen) s->last_gen = gen;
            return;
        }
        if (!s->used && !free_slot) {
            free_slot = s;
        }
    }
    dsm_barrier_seen_t *dst = free_slot ? free_slot : &ctx->sync.barrier_seen[h];
    dst->used       = 1;
    dst->barrier_id = id;
    dst->last_gen   = gen;
}

/*
 * Registra una espera local en la tabla del modulo. La tabla es fija y las
 * entradas se reutilizan; el semaforo se inicializa una sola vez en sync_init.
 * Devuelve NULL si no queda ninguna entrada libre.
 */
static dsm_sync_pending_t *sync_pending_add(dsm_ctx_t *ctx, uint8_t kind,
                                            uint32_t key)
{
    dsm_sync_pending_t *p = NULL;

    pthread_mutex_lock(&ctx->sync.mu);
    for (int i = 0; i < DSM_SYNC_PENDING; i++) {
        dsm_sync_pending_t *c = &ctx->sync.pending[i];
        if (!c->active) {
            /* Una concesion inmediata puede dejar su permiso en el semaforo
             * sin que el llamador llegue a esperar: se descarta el permiso
             * sobrante para que la siguiente espera no lo confunda con una
             * respuesta. */
            while (sem_trywait(&c->sem) == 0) {
            }
            c->kind   = kind;
            c->key    = key;
            c->req_id = sync_new_req(ctx);
            /* Cada barrera conserva la última generación completada para que
             * un BARRIER_GO retransmitido de la ronda anterior no despierte la
             * ronda siguiente. */
            c->gen    = (kind == DSM_SYNC_WAIT_BARRIER)
                            ? (sync_barrier_seen_get_locked(ctx, key) + 1u)
                            : 0u;
            c->done   = 0;
            c->result = DSM_ERR_TIMEOUT;
            c->active = 1;
            atomic_fetch_add_explicit(&ctx->ctr.wait_pool_used, 1,
                                      memory_order_relaxed);
            p = c;
            break;
        }
    }
    pthread_mutex_unlock(&ctx->sync.mu);
    return p;
}

static void sync_pending_release(dsm_ctx_t *ctx, dsm_sync_pending_t *p)
{
    pthread_mutex_lock(&ctx->sync.mu);
    p->active = 0;
    p->done   = 0;
    atomic_fetch_sub_explicit(&ctx->ctr.wait_pool_used, 1,
                              memory_order_relaxed);
    pthread_mutex_unlock(&ctx->sync.mu);
}

/* Registra una espera de acuse identificada por el req_id de la trama enviada. */
static dsm_sync_pending_t *sync_ack_begin(dsm_ctx_t *ctx, uint32_t req_id)
{
    dsm_sync_pending_t *p = sync_pending_add(ctx, DSM_SYNC_WAIT_ACK, 0);
    if (!p) return NULL;

    pthread_mutex_lock(&ctx->sync.mu);
    p->req_id = req_id;
    pthread_mutex_unlock(&ctx->sync.mu);
    return p;
}

/*
 * Marca la espera como completada y despierta al hilo que la sostiene. Se
 * invoca con sync.mu tomado, igual que pending_complete en net.c: el post solo
 * ocurre mientras el mutex garantiza que la entrada sigue siendo del llamante.
 */
static void sync_pending_complete_locked(dsm_ctx_t *ctx, dsm_sync_pending_t *p,
                                         int result)
{
    (void)ctx;
    p->result = result;
    p->done   = 1;
    if (sem_post(&p->sem) != 0) {
        p->result = DSM_ERR_NET;
    }
}

/* Despierta la espera concreta identificada por req_id. Devuelve verdadero
 * si la entrada pertenecía a una espera local de este módulo. */
static bool sync_pending_wake_req(dsm_ctx_t *ctx, uint32_t req_id, int result)
{
    bool found = false;

    pthread_mutex_lock(&ctx->sync.mu);
    for (int i = 0; i < DSM_SYNC_PENDING; i++) {
        dsm_sync_pending_t *c = &ctx->sync.pending[i];
        if (c->active && c->req_id == req_id && !c->done) {
            sync_pending_complete_locked(ctx, c, result);
            found = true;
            break;
        }
    }
    pthread_mutex_unlock(&ctx->sync.mu);
    return found;
}

/* Una concesión en el propio nodo puede corresponder a una petición local
 * (espera de este módulo) o a una remota migrada cuyo nuevo custodio somos
 * nosotros. En el segundo caso la espera vive en la tabla de red. Devuelve
 * true si encontró y despertó al esperador vigente. */
static bool sync_wake_waiter(dsm_ctx_t *ctx, uint32_t req_id)
{
    if (sync_pending_wake_req(ctx, req_id, DSM_OK)) return true;

    pthread_mutex_lock(&ctx->net.pending_mu);
    for (uint32_t b = 0; b < 1024; b++) {
        for (pending_req_t *q = ctx->net.pending[b]; q; q = q->next) {
            if (q->req_id == req_id) {
                if (!q->completed) {
                    q->status    = DSM_ST_OK;
                    q->result    = DSM_OK;
                    q->completed = 1;
                    if (sem_post(&q->sem) != 0) q->result = DSM_ERR_NET;
                    pthread_mutex_unlock(&ctx->net.pending_mu);
                    return true;
                }
                pthread_mutex_unlock(&ctx->net.pending_mu);
                return false;
            }
        }
    }
    pthread_mutex_unlock(&ctx->net.pending_mu);
    return false;
}

/*
 * Despierta las esperas de barrera de un identificador cuya generacion es
 * anterior a la anunciada. Asi un aviso repetido o atrasado no libera a quien
 * todavia no ha llegado a la ronda siguiente.
 */
static void sync_pending_wake_barrier(dsm_ctx_t *ctx, uint32_t key,
                                      uint32_t generation)
{
    pthread_mutex_lock(&ctx->sync.mu);
    if (generation > 1u) {
        sync_barrier_seen_set_locked(ctx, key, generation - 1u);
    }
    for (int i = 0; i < DSM_SYNC_PENDING; i++) {
        dsm_sync_pending_t *c = &ctx->sync.pending[i];
        if (c->active && c->kind == DSM_SYNC_WAIT_BARRIER && c->key == key &&
            !c->done && c->gen < generation) {
            c->gen = generation;
            sync_pending_complete_locked(ctx, c, DSM_OK);
        }
    }
    pthread_mutex_unlock(&ctx->sync.mu);
}

/* Espera acotada sobre el semaforo de una entrada local. */
static int sync_pending_wait(dsm_ctx_t *ctx, dsm_sync_pending_t *p,
                             uint32_t timeout_ms)
{
    struct timespec deadline;
    int rc;

    (void)ctx;
    sync_deadline(&deadline, timeout_ms);
    do {
        rc = sem_timedwait(&p->sem, &deadline);
    } while (rc != 0 && errno == EINTR);

    if (rc != 0) {
        return (errno == ETIMEDOUT) ? DSM_ERR_TIMEOUT : DSM_ERR_NET;
    }
    return p->result;
}

/* --- Tabla de cerrojos del custodio --- */

/* Slot de directorio de un cerrojo. Con create en cero solo busca uno ya
 * existente y devuelve NULL si no lo hay. */
static dsm_lock_dir_t *sync_lock_slot(dsm_ctx_t *ctx, uint32_t id, int create)
{
    uint32_t h = (id * UINT32_C(2654435761)) % DSM_LOCK_SLOTS;
    dsm_lock_dir_t *free_slot = NULL;

    for (uint32_t i = 0; i < DSM_LOCK_SLOTS; i++) {
        dsm_lock_dir_t *e = &ctx->sync.locks[(h + i) % DSM_LOCK_SLOTS];
        if (e->used && e->lock_id == id) return e;
        if (!e->used && !free_slot) free_slot = e;
    }
    if (!create || !free_slot) return NULL;

    memset(free_slot, 0, sizeof(*free_slot));
    free_slot->used       = 1;
    free_slot->lock_id    = id;
    free_slot->owner_slot = DSM_SLOT_NONE;
    return free_slot;
}

static int sync_lock_queue_push(dsm_lock_dir_t *e, uint32_t slot, uint32_t req)
{
    if (e->count >= DSM_LOCK_QUEUE) return 0;
    e->wait_queue[e->tail] = slot;
    e->wait_req[e->tail]   = req;
    e->tail = (uint8_t)((e->tail + 1) % DSM_LOCK_QUEUE);
    e->count++;
    return 1;
}

static int sync_lock_queue_has(const dsm_lock_dir_t *e, uint32_t slot,
                               uint32_t req)
{
    for (uint32_t i = 0; i < e->count; i++) {
        uint32_t idx = (uint32_t)((e->head + i) % DSM_LOCK_QUEUE);
        if (e->wait_queue[idx] == slot && e->wait_req[idx] == req) return 1;
    }
    return 0;
}

static int sync_lock_queue_pop(dsm_lock_dir_t *e, uint32_t *slot, uint32_t *req)
{
    if (e->count == 0) return 0;
    *slot = e->wait_queue[e->head];
    *req  = e->wait_req[e->head];
    e->head = (uint8_t)((e->head + 1) % DSM_LOCK_QUEUE);
    e->count--;
    return 1;
}

static void sync_lock_queue_remove(dsm_lock_dir_t *e, uint32_t slot,
                                   uint32_t req)
{
    uint32_t n = e->count;
    uint32_t out_slot[DSM_LOCK_QUEUE];
    uint32_t out_req[DSM_LOCK_QUEUE];
    uint32_t kept = 0;

    for (uint32_t i = 0; i < n; i++) {
        uint32_t idx = (uint32_t)((e->head + i) % DSM_LOCK_QUEUE);
        if (e->wait_queue[idx] == slot && e->wait_req[idx] == req) {
            continue;
        }
        out_slot[kept] = e->wait_queue[idx];
        out_req[kept]  = e->wait_req[idx];
        kept++;
    }

    for (uint32_t i = 0; i < kept; i++) {
        uint32_t idx = (uint32_t)((e->head + i) % DSM_LOCK_QUEUE);
        e->wait_queue[idx] = out_slot[i];
        e->wait_req[idx]   = out_req[i];
    }
    e->count = (uint8_t)kept;
    e->tail  = (uint8_t)((e->head + kept) % DSM_LOCK_QUEUE);
}

/* --- Envio de mensajes de sincronizacion --- */

/*
 * Envia una trama de sincronizacion sobre un enlace recien abierto. El
 * descubrimiento deja una conexion saliente sin usar hacia el par, y el
 * listener la cierra al vencer su plazo de lectura; un mensaje que reutilizara
 * ese descriptor se perderia sin que el emisor lo note. Cerrar el enlace antes
 * de enviar obliga a peer_ensure_connected a abrir uno nuevo, y el reintento
 * cubre el caso de una conexion caida a mitad del envio.
 */
static int sync_send_msg(dsm_ctx_t *ctx, uint32_t dst, const msg_header_t *hdr,
                         const void *payload)
{
    peer_mark_down(ctx, dst);
    int rc = dsm_net_send(ctx, dst, hdr, payload);
    if (rc != DSM_OK) {
        rc = dsm_net_send(ctx, dst, hdr, payload);
    }
    return rc;
}

static int sync_send_lock_grant(dsm_ctx_t *ctx, uint32_t dst, uint32_t id,
                                uint32_t req_id)
{
    msg_header_t hdr;
    memset(&hdr, 0, sizeof(hdr));
    hdr.magic         = DSM_MAGIC;
    hdr.cluster_id    = ctx->cfg.cluster_id;
    hdr.proto_version = DSM_PROTO_VERSION;
    hdr.type          = MSG_LOCK_GRANT;
    hdr.src_slot      = ctx->memb.self_slot;
    hdr.dst_slot      = dst;
    hdr.req_id        = req_id;
    hdr.page_id       = id;
    hdr.epoch         = atomic_load(&ctx->sync.epoch);

    return sync_send_msg(ctx, dst, &hdr, NULL);
}

static int sync_send_lock_req(dsm_ctx_t *ctx, uint32_t dst, uint32_t id,
                              uint32_t req_id)
{
    msg_header_t hdr;
    memset(&hdr, 0, sizeof(hdr));
    hdr.magic         = DSM_MAGIC;
    hdr.cluster_id    = ctx->cfg.cluster_id;
    hdr.proto_version = DSM_PROTO_VERSION;
    hdr.type          = MSG_LOCK_REQ;
    hdr.src_slot      = ctx->memb.self_slot;
    hdr.dst_slot      = dst;
    hdr.req_id        = req_id;
    hdr.page_id       = id;
    hdr.epoch         = atomic_load(&ctx->sync.epoch);

    return sync_send_msg(ctx, dst, &hdr, NULL);
}

static int sync_send_lock_rel(dsm_ctx_t *ctx, uint32_t dst, uint32_t id,
                              uint32_t req_id)
{
    msg_header_t hdr;
    memset(&hdr, 0, sizeof(hdr));
    hdr.magic         = DSM_MAGIC;
    hdr.cluster_id    = ctx->cfg.cluster_id;
    hdr.proto_version = DSM_PROTO_VERSION;
    hdr.type          = MSG_LOCK_REL;
    hdr.src_slot      = ctx->memb.self_slot;
    hdr.dst_slot      = dst;
    hdr.req_id        = req_id;
    hdr.page_id       = id;
    hdr.epoch         = atomic_load(&ctx->sync.epoch);

    return sync_send_msg(ctx, dst, &hdr, NULL);
}

/* El PROBE distingue el acuse de una concesion de una liberación ordinaria:
 * ambos viajan en MSG_LOCK_REL pero solo el segundo suelta el cerrojo. */
void sync_send_lock_ack(dsm_ctx_t *ctx, uint32_t dst, uint32_t id,
                        uint32_t req_id)
{
    msg_header_t hdr;
    memset(&hdr, 0, sizeof(hdr));
    hdr.magic         = DSM_MAGIC;
    hdr.cluster_id    = ctx->cfg.cluster_id;
    hdr.proto_version = DSM_PROTO_VERSION;
    hdr.type          = MSG_LOCK_REL;
    hdr.src_slot      = ctx->memb.self_slot;
    hdr.dst_slot      = dst;
    hdr.req_id        = req_id;
    hdr.page_id       = id;
    hdr.epoch         = atomic_load(&ctx->sync.epoch);
    hdr.flags         = DSM_FLAG_PROBE;

    (void)sync_send_msg(ctx, dst, &hdr, NULL);
}

static int sync_send_barrier_arrive(dsm_ctx_t *ctx, uint32_t dst, uint32_t id,
                                    uint32_t n, uint32_t req_id,
                                    uint32_t min_gen)
{
    uint8_t payload[8];
    uint32_t n_net  = htonl(n);
    uint32_t gen_net = htonl(min_gen);
    memcpy(payload, &n_net, 4);
    memcpy(payload + 4, &gen_net, 4);

    msg_header_t hdr;
    memset(&hdr, 0, sizeof(hdr));
    hdr.magic         = DSM_MAGIC;
    hdr.cluster_id    = ctx->cfg.cluster_id;
    hdr.proto_version = DSM_PROTO_VERSION;
    hdr.type          = MSG_BARRIER_ARRIVE;
    hdr.src_slot      = ctx->memb.self_slot;
    hdr.dst_slot      = dst;
    hdr.req_id        = req_id;
    hdr.page_id       = id;
    hdr.epoch         = atomic_load(&ctx->memb.epoch);
    hdr.payload_len   = 8;

    return sync_send_msg(ctx, dst, &hdr, payload);
}

static int sync_send_barrier_go(dsm_ctx_t *ctx, uint32_t dst, uint32_t id,
                                uint32_t generation, uint32_t req_id,
                                uint8_t flags)
{
    uint8_t payload[4];
    uint32_t gen_net = htonl(generation);
    memcpy(payload, &gen_net, 4);

    msg_header_t hdr;
    memset(&hdr, 0, sizeof(hdr));
    hdr.magic         = DSM_MAGIC;
    hdr.cluster_id    = ctx->cfg.cluster_id;
    hdr.proto_version = DSM_PROTO_VERSION;
    hdr.type          = MSG_BARRIER_GO;
    hdr.src_slot      = ctx->memb.self_slot;
    hdr.dst_slot      = dst;
    hdr.req_id        = req_id;
    hdr.page_id       = id;
    hdr.epoch         = atomic_load(&ctx->memb.epoch);
    hdr.flags         = flags;
    hdr.payload_len   = 4;

    return sync_send_msg(ctx, dst, &hdr, payload);
}

/* Entrega una concesion o un aviso de barrera y reenvia como maximo
 * REQUEST_RETRIES veces dentro del presupuesto total LOCK_TIMEOUT_MS,
 * repartiendo el plazo restante entre los intentos para que cada reintento
 * aguarde su acuse. */
static int sync_deliver_with_ack(dsm_ctx_t *ctx, uint32_t dst, uint32_t id,
                                 uint32_t req_id, uint32_t generation,
                                 bool is_barrier)
{
    dsm_sync_pending_t *ack = sync_ack_begin(ctx, req_id);
    if (!ack) {
        return is_barrier
                   ? sync_send_barrier_go(ctx, dst, id, generation, req_id, 0)
                   : sync_send_lock_grant(ctx, dst, id, req_id);
    }

    uint32_t limit = sync_timeout_ms(ctx);
    uint32_t retries = ctx->cfg.request_retries ? ctx->cfg.request_retries : 1u;
    if (retries > DSM_MAX_REQUEST_RETRIES) retries = DSM_MAX_REQUEST_RETRIES;

    uint64_t start = mono_ms();
    int rc = DSM_ERR_TIMEOUT;
    for (uint32_t attempt = 0; attempt < retries; attempt++) {
        uint64_t elapsed = mono_ms() - start;
        if (elapsed >= limit) {
            rc = DSM_ERR_TIMEOUT;
            break;
        }
        int send_rc = is_barrier
                          ? sync_send_barrier_go(ctx, dst, id, generation, req_id, 0)
                          : sync_send_lock_grant(ctx, dst, id, req_id);
        if (send_rc != DSM_OK) {
            rc = DSM_ERR_NET;
            break;
        }
        elapsed = mono_ms() - start;
        if (elapsed >= limit) {
            rc = DSM_ERR_TIMEOUT;
            break;
        }
        uint32_t remain = (uint32_t)(limit - elapsed);
        uint32_t rem_attempts = retries - attempt;
        uint32_t wait_ms = remain / rem_attempts;
        if (wait_ms == 0) wait_ms = remain;
        rc = sync_pending_wait(ctx, ack, wait_ms);
        if (rc == DSM_OK) break;
    }
    sync_pending_release(ctx, ack);
    return rc;
}

static int sync_deliver_grant(dsm_ctx_t *ctx, uint32_t dst, uint32_t id,
                              uint32_t req_id)
{
    return sync_deliver_with_ack(ctx, dst, id, req_id, 0, false);
}

static int sync_deliver_barrier_go(dsm_ctx_t *ctx, uint32_t dst, uint32_t id,
                                   uint32_t generation, uint32_t req_id)
{
    return sync_deliver_with_ack(ctx, dst, id, req_id, generation, true);
}

/* --- Peticiones de cerrojo en la tabla de red --- */

/* Enlaza una peticion en la tabla que consulta pending_complete. */
static void sync_net_pending_add(dsm_ctx_t *ctx, pending_req_t *pending)
{
    uint32_t bucket = pending->req_id % 1024u;
    pthread_mutex_lock(&ctx->net.pending_mu);
    pending->next = ctx->net.pending[bucket];
    ctx->net.pending[bucket] = pending;
    atomic_fetch_add_explicit(&ctx->ctr.pending_count, 1, memory_order_relaxed);
    pthread_mutex_unlock(&ctx->net.pending_mu);
}

static void sync_net_pending_del(dsm_ctx_t *ctx, pending_req_t *pending)
{
    uint32_t bucket = pending->req_id % 1024u;

    pthread_mutex_lock(&ctx->net.pending_mu);
    pending_req_t **link = &ctx->net.pending[bucket];
    while (*link) {
        if (*link == pending) {
            *link = pending->next;
            atomic_fetch_sub_explicit(&ctx->ctr.pending_count, 1,
                                      memory_order_relaxed);
            break;
        }
        link = &(*link)->next;
    }
    pthread_mutex_unlock(&ctx->net.pending_mu);
}

/* --- Propiedad local del cerrojo --- */

static dsm_sync_held_t *sync_held_find_locked(dsm_ctx_t *ctx, uint32_t id)
{
    pthread_t self = pthread_self();
    for (int i = 0; i < DSM_MAX_HELD; i++) {
        dsm_sync_held_t *h = &ctx->sync.held[i];
        if (h->active && h->lock_id == id && pthread_equal(h->owner, self)) {
            return h;
        }
    }
    return NULL;
}

/* Busca una propiedad por identificador de peticion, sin exigir el hilo
 * propietario: los grant duplicados los atiende un worker, no el hilo que
 * adquirio el cerrojo. El req_id identifica la concesion de forma univoca. */
static dsm_sync_held_t *sync_held_find_req(dsm_ctx_t *ctx, uint32_t id,
                                           uint32_t req_id)
{
    for (int i = 0; i < DSM_MAX_HELD; i++) {
        dsm_sync_held_t *h = &ctx->sync.held[i];
        if (h->active && h->lock_id == id && h->req_id == req_id) {
            return h;
        }
    }
    return NULL;
}

static int sync_held_add(dsm_ctx_t *ctx, uint32_t id, uint32_t req_id)
{
    int rc = DSM_ERR_NO_SPACE;

    pthread_mutex_lock(&ctx->sync.mu);
    for (int i = 0; i < DSM_MAX_HELD; i++) {
        dsm_sync_held_t *h = &ctx->sync.held[i];
        if (!h->active) {
            h->lock_id = id;
            h->req_id  = req_id;
            h->owner   = pthread_self();
            h->active  = 1;
            rc = DSM_OK;
            break;
        }
    }
    pthread_mutex_unlock(&ctx->sync.mu);
    return rc;
}

static int sync_held_remove(dsm_ctx_t *ctx, uint32_t id, uint32_t *out_req)
{
    int rc = DSM_ERR_INVALID;

    pthread_mutex_lock(&ctx->sync.mu);
    dsm_sync_held_t *h = sync_held_find_locked(ctx, id);
    if (h) {
        if (out_req) *out_req = h->req_id;
        h->active = 0;
        rc = DSM_OK;
    }
    pthread_mutex_unlock(&ctx->sync.mu);
    return rc;
}

/* --- Peticiones propias en vuelo hacia otro custodio --- */

static void sync_remote_wait_add(dsm_ctx_t *ctx, uint32_t lock_id, uint32_t req_id)
{
    pthread_mutex_lock(&ctx->sync.mu);
    for (uint32_t i = 0; i < DSM_SYNC_REMOTE_WAIT; i++) {
        dsm_sync_remote_wait_t *w = &ctx->sync.remote_wait[i];
        if (!w->active) {
            w->lock_id = lock_id;
            w->req_id  = req_id;
            w->active  = 1;
            break;
        }
    }
    pthread_mutex_unlock(&ctx->sync.mu);
}

static void sync_remote_wait_del(dsm_ctx_t *ctx, uint32_t req_id)
{
    pthread_mutex_lock(&ctx->sync.mu);
    for (uint32_t i = 0; i < DSM_SYNC_REMOTE_WAIT; i++) {
        dsm_sync_remote_wait_t *w = &ctx->sync.remote_wait[i];
        if (w->active && w->req_id == req_id) {
            w->active = 0;
            break;
        }
    }
    pthread_mutex_unlock(&ctx->sync.mu);
}

/* --- Concesion en el custodio --- */

/*
 * Entrega el cerrojo al siguiente de la cola o lo deja libre. Se invoca sin el
 * mutex tomado y no lo retiene durante el envio de la concesion.
 */
static void sync_lock_handoff(dsm_ctx_t *ctx, dsm_lock_dir_t *e)
{
    for (;;) {
        uint32_t dst = DSM_SLOT_NONE;
        uint32_t req = 0;
        uint32_t id;

        /* Si el plazo de recogida venció sin que llegaran todos los informes,
         * la entrega se reanuda con el estado acumulado. */
        pthread_mutex_lock(&ctx->sync.mu);
        bool need_finalize = ctx->sync.migrate_active &&
                             mono_ms() >= ctx->sync.migrate_deadline_ms;
        pthread_mutex_unlock(&ctx->sync.mu);
        if (need_finalize) {
            sync_migrate_finalize(ctx);
        }

        pthread_mutex_lock(&ctx->sync.mu);
        /* Una entrada que no fue reconstruida por la migración vigente
         * pertenece a una época anterior. Un dueño de esa época ya no puede
         * conservar el cerrojo: se descarta antes de entregarlo. */
        if (!ctx->sync.migrate_active && e->epoch != 0 &&
            e->epoch < ctx->sync.migrate_epoch) {
            e->owner_slot = DSM_SLOT_NONE;
            e->owner_req  = 0;
            e->head = e->tail = e->count = 0;
            e->epoch = ctx->sync.migrate_epoch;
        }
        /* Durante la migración todavía pueden llegar informes de dueños: se
         * conservan las peticiones en cola hasta que el estado esté completo. */
        if (ctx->sync.migrate_active || e->owner_slot != DSM_SLOT_NONE) {
            pthread_mutex_unlock(&ctx->sync.mu);
            return;
        }
        if (!sync_lock_queue_pop(e, &dst, &req)) {
            pthread_mutex_unlock(&ctx->sync.mu);
            return;
        }
        e->owner_slot = dst;
        e->owner_req  = req;
        id = e->lock_id;
        pthread_mutex_unlock(&ctx->sync.mu);

        if (dst == ctx->memb.self_slot) {
            if (sync_wake_waiter(ctx, req)) {
                return;
            }
            /* El esperador local ya venció antes de recibir el turno: se
             * revoca la propiedad local y se avanza al siguiente de la cola. */
            pthread_mutex_lock(&ctx->sync.mu);
            if (e->owner_slot == dst && e->owner_req == req) {
                e->owner_slot = DSM_SLOT_NONE;
                e->owner_req  = 0;
            }
            pthread_mutex_unlock(&ctx->sync.mu);
            continue;
        }

        if (sync_deliver_grant(ctx, dst, id, req) == DSM_OK) {
            return;
        }

        /* Sin enlace con el solicitante: se deshace la concesion y se atiende
         * al siguiente para no dejar el cerrojo retenido por una peticion que
         * nunca llego a su destino. */
        pthread_mutex_lock(&ctx->sync.mu);
        if (e->owner_slot == dst && e->owner_req == req) {
            e->owner_slot = DSM_SLOT_NONE;
            e->owner_req  = 0;
        }
        pthread_mutex_unlock(&ctx->sync.mu);
    }
}

static void sync_lock_release(dsm_ctx_t *ctx, dsm_lock_dir_t *e,
                              uint32_t owner_slot, uint32_t owner_req)
{
    int released = 0;

    pthread_mutex_lock(&ctx->sync.mu);
    if (e->owner_slot == owner_slot && e->owner_req == owner_req) {
        e->owner_slot = DSM_SLOT_NONE;
        e->owner_req  = 0;
        released = 1;
    }
    pthread_mutex_unlock(&ctx->sync.mu);

    if (released) {
        sync_lock_handoff(ctx, e);
    }
}

/* --- Concesion local directa --- */

/*
 * Intenta conceder el cerrojo en el custodio local. Devuelve DSM_OK cuando la
 * concesion ya se registro, DSM_ERR_AGAIN cuando la peticion quedo en cola y
 * un error negativo cuando no hay recursos.
 */
static int sync_lock_local_request(dsm_ctx_t *ctx, dsm_sync_pending_t *p,
                                   uint32_t id)
{
    uint32_t self = ctx->memb.self_slot;
    int rc = DSM_ERR_AGAIN;

    pthread_mutex_lock(&ctx->sync.mu);
    dsm_lock_dir_t *e = sync_lock_slot(ctx, id, 1);
    if (!e) {
        pthread_mutex_unlock(&ctx->sync.mu);
        return DSM_ERR_NO_SPACE;
    }
    if (e->owner_slot == DSM_SLOT_NONE && e->count == 0 &&
        !ctx->sync.migrate_active) {
        e->owner_slot = self;
        e->owner_req  = p->req_id;
        sync_pending_complete_locked(ctx, p, DSM_OK);
        rc = DSM_OK;
    } else if (!sync_lock_queue_push(e, self, p->req_id)) {
        rc = DSM_ERR_NO_SPACE;
    }
    pthread_mutex_unlock(&ctx->sync.mu);
    return rc;
}

/* Retira una peticion propia de la cola tras agotarse el plazo. */
static void sync_lock_local_withdraw(dsm_ctx_t *ctx, uint32_t id, uint32_t req)
{
    uint32_t self = ctx->memb.self_slot;

    pthread_mutex_lock(&ctx->sync.mu);
    dsm_lock_dir_t *e = sync_lock_slot(ctx, id, 0);
    if (e) {
        if (e->owner_slot == self && e->owner_req == req) {
            e->owner_slot = DSM_SLOT_NONE;
            e->owner_req  = 0;
        } else {
            sync_lock_queue_remove(e, self, req);
        }
    }
    pthread_mutex_unlock(&ctx->sync.mu);

    if (e) {
        sync_lock_handoff(ctx, e);
    }
}

/* Libera o retira una petición abandonada consultando el custodio vigente en
 * el anillo: si migró a este nodo durante la espera, se retira en local. */
static void sync_release_abandoned(dsm_ctx_t *ctx, uint32_t lock_id,
                                   uint32_t req_id)
{
    uint32_t cur_home = ring_home_of(ctx, lock_id);
    if (cur_home == ctx->memb.self_slot) {
        sync_lock_local_withdraw(ctx, lock_id, req_id);
    } else if (cur_home < MAX_NODES) {
        (void)sync_send_lock_rel(ctx, cur_home, lock_id, req_id);
    }
}

/* --- API de cerrojos --- */

int sync_lock(dsm_ctx_t *ctx, uint32_t lock_id)
{
    uint32_t self = ctx->memb.self_slot;
    uint32_t home = ring_home_of(ctx, lock_id);
    uint32_t timeout_ms = sync_timeout_ms(ctx);
    dsm_sync_pending_t *p;
    int rc;

    if (self == DSM_SLOT_NONE) return DSM_ERR_NOT_INIT;

    pthread_mutex_lock(&ctx->sync.mu);
    int already = (sync_held_find_locked(ctx, lock_id) != NULL);
    pthread_mutex_unlock(&ctx->sync.mu);
    if (already) return DSM_ERR_BUSY;

    p = sync_pending_add(ctx, DSM_SYNC_WAIT_LOCK, lock_id);
    if (!p) return DSM_ERR_NO_SPACE;

    if (home == self) {
        rc = sync_lock_local_request(ctx, p, lock_id);
        if (rc == DSM_OK) {
            uint32_t req = p->req_id;
            sync_pending_release(ctx, p);
            rc = sync_held_add(ctx, lock_id, req);
            if (rc != DSM_OK) {
                sync_lock_local_withdraw(ctx, lock_id, req);
            }
            return rc;
        }
        if (rc == DSM_ERR_AGAIN) {
            rc = sync_pending_wait(ctx, p, timeout_ms);
            if (rc == DSM_OK) {
                uint32_t req = p->req_id;
                sync_pending_release(ctx, p);
                rc = sync_held_add(ctx, lock_id, req);
                if (rc != DSM_OK) {
                    sync_lock_local_withdraw(ctx, lock_id, req);
                }
                return rc;
            }
            sync_lock_local_withdraw(ctx, lock_id, p->req_id);
        }
        sync_pending_release(ctx, p);
        return rc;
    }

    /* Cerrojo remoto: el semaforo vive en una pending_req_t de la tabla de red,
     * igual que en dsm_net_rpc, y MSG_LOCK_GRANT lo despierta desde el
     * listener. */
    pending_req_t pending;
    memset(&pending, 0, sizeof(pending));
    pending.req_id = p->req_id;
    pending.result = DSM_ERR_TIMEOUT;
    uint32_t req_id = p->req_id;
    sync_pending_release(ctx, p);

    if (sem_init(&pending.sem, 0, 0) != 0) {
        return DSM_ERR_MEM;
    }
    sync_net_pending_add(ctx, &pending);
    sync_remote_wait_add(ctx, lock_id, req_id);

    rc = sync_send_lock_req(ctx, home, lock_id, req_id);
    if (rc != DSM_OK) {
        sync_remote_wait_del(ctx, req_id);
        sync_net_pending_del(ctx, &pending);
        sem_destroy(&pending.sem);
        return rc;
    }

    struct timespec deadline;
    sync_deadline(&deadline, timeout_ms);
    int wait_rc;
    do {
        wait_rc = sem_timedwait(&pending.sem, &deadline);
    } while (wait_rc != 0 && errno == EINTR);

    if (wait_rc != 0) {
        bool late_completed = false;
        int p_rc = DSM_ERR_TIMEOUT;
        uint16_t p_status = DSM_ST_OK;

        /* La entrada sigue visible en la tabla de red hasta confirmar su
         * estado: si ya completó, se registra en held[] antes de retirarla para
         * que ningún LOCK_GRANT duplicado la vea ausente en ambos sitios. */
        pthread_mutex_lock(&ctx->net.pending_mu);
        if (pending.completed) {
            late_completed = true;
            p_rc     = pending.result;
            p_status = pending.status;
        } else {
            uint32_t bucket = pending.req_id % 1024u;
            pending_req_t **link = &ctx->net.pending[bucket];
            while (*link) {
                if (*link == &pending) {
                    *link = pending.next;
                    atomic_fetch_sub_explicit(&ctx->ctr.pending_count, 1,
                                              memory_order_relaxed);
                    break;
                }
                link = &(*link)->next;
            }
        }
        pthread_mutex_unlock(&ctx->net.pending_mu);

        if (late_completed) {
            if (p_rc == DSM_OK && p_status == DSM_ST_OK) {
                rc = sync_held_add(ctx, lock_id, req_id);
                sync_remote_wait_del(ctx, req_id);
                sync_net_pending_del(ctx, &pending);
                sem_destroy(&pending.sem);
                if (rc != DSM_OK) {
                    sync_release_abandoned(ctx, lock_id, req_id);
                }
                return rc;
            }
            sync_remote_wait_del(ctx, req_id);
            sync_net_pending_del(ctx, &pending);
            sem_destroy(&pending.sem);
            if (p_rc != DSM_OK) return p_rc;
            return (p_status == DSM_ST_BUSY) ? DSM_ERR_BUSY : DSM_ERR_NO_SPACE;
        }

        sync_remote_wait_del(ctx, req_id);
        sem_destroy(&pending.sem);
        sync_release_abandoned(ctx, lock_id, req_id);
        return DSM_ERR_TIMEOUT;
    }

    pthread_mutex_lock(&ctx->net.pending_mu);
    rc = pending.result;
    uint16_t status = pending.status;
    pthread_mutex_unlock(&ctx->net.pending_mu);

    if (rc == DSM_OK && status == DSM_ST_OK) {
        /* Registrar en held[] antes de retirar de net.pending evita la ventana
         * en la que un GRANT retransmitido iría a sync_on_lock_grant y vería
         * !held. */
        rc = sync_held_add(ctx, lock_id, req_id);
        sync_remote_wait_del(ctx, req_id);
        sync_net_pending_del(ctx, &pending);
        sem_destroy(&pending.sem);
        if (rc != DSM_OK) {
            sync_release_abandoned(ctx, lock_id, req_id);
        }
        return rc;
    }

    sync_remote_wait_del(ctx, req_id);
    sync_net_pending_del(ctx, &pending);
    sem_destroy(&pending.sem);
    if (rc != DSM_OK) return rc;
    return (status == DSM_ST_BUSY) ? DSM_ERR_BUSY : DSM_ERR_NO_SPACE;
}

int sync_unlock(dsm_ctx_t *ctx, uint32_t lock_id)
{
    uint32_t req_id = 0;
    uint32_t self = ctx->memb.self_slot;
    int rc = sync_held_remove(ctx, lock_id, &req_id);
    if (rc != DSM_OK) return rc;

    uint32_t home = ring_home_of(ctx, lock_id);
    if (home == self) {
        pthread_mutex_lock(&ctx->sync.mu);
        dsm_lock_dir_t *e = sync_lock_slot(ctx, lock_id, 0);
        pthread_mutex_unlock(&ctx->sync.mu);
        if (e) {
            sync_lock_release(ctx, e, self, req_id);
        }
        return DSM_OK;
    }

    return sync_send_lock_rel(ctx, home, lock_id, req_id);
}

/* --- Barreras --- */

static dsm_barrier_dir_t *sync_barrier_slot(dsm_ctx_t *ctx, uint32_t id)
{
    uint32_t h = (id * UINT32_C(2654435761)) % DSM_BARRIER_SLOTS;
    dsm_barrier_dir_t *recyclable = NULL;

    for (uint32_t i = 0; i < DSM_BARRIER_SLOTS; i++) {
        dsm_barrier_dir_t *b = &ctx->sync.barriers[(h + i) % DSM_BARRIER_SLOTS];
        if (b->used && b->barrier_id == id) return b;
        if (!b->used) {
            memset(b, 0, sizeof(*b));
            b->used       = 1;
            b->barrier_id = id;
            b->threshold  = 0;
            b->count      = 0;
            b->generation = 1;
            return b;
        }
        /* Una entrada entre rondas (sin umbral ni arribos) se puede reciclar
         * para otro identificador en lugar de agotar la tabla. */
        if (!recyclable && b->threshold == 0 && b->count == 0) {
            recyclable = b;
        }
    }
    if (recyclable) {
        memset(recyclable, 0, sizeof(*recyclable));
        recyclable->used       = 1;
        recyclable->barrier_id = id;
        recyclable->generation = 1;
        return recyclable;
    }
    return NULL;
}

/* Anota un arribo en el custodio y difunde MSG_BARRIER_GO al completarse. */
static int sync_barrier_arrive(dsm_ctx_t *ctx, uint32_t id, uint32_t n,
                               uint32_t src, uint32_t min_gen)
{
    if (src >= MAX_NODES || n == 0) return DSM_ERR_INVALID;
    /* Una generación reservada (UINT32_MAX) haría desbordar el contador a 0 y
     * dejaría una ronda sin poder despertar a nadie. */
    if (min_gen == UINT32_MAX) return DSM_ERR_INVALID;

    uint32_t release[MAX_NODES];
    uint32_t nrelease = 0;
    uint32_t generation;
    uint32_t self = ctx->memb.self_slot;
    int broadcast = 0;

    pthread_mutex_lock(&ctx->sync.mu);
    dsm_barrier_dir_t *b = sync_barrier_slot(ctx, id);
    if (!b) {
        pthread_mutex_unlock(&ctx->sync.mu);
        return DSM_ERR_NO_SPACE;
    }
    /* El primer arribo fija el umbral de la ronda. Un participante que anuncie
     * otro valor no altera el estado de la barrera. */
    if (b->threshold != 0 && n != b->threshold) {
        pthread_mutex_unlock(&ctx->sync.mu);
        return DSM_ERR_INVALID;
    }
    if (b->threshold == 0) {
        b->threshold = n;
        memset(b->arrived_map, 0, sizeof(b->arrived_map));
    }
    if (min_gen >= b->generation) {
        b->generation = min_gen + 1u;
    }

    uint32_t byte = src / 8u;
    uint8_t  bit  = (uint8_t)(1u << (src % 8u));
    if ((b->arrived_map[byte] & bit) == 0) {
        b->arrived_map[byte] |= bit;
        b->count++;
    }

    if (b->count >= b->threshold) {
        for (uint32_t s = 0; s < MAX_NODES; s++) {
            if ((b->arrived_map[s / 8u] & (1u << (s % 8u))) != 0 &&
                s != self) {
                release[nrelease++] = s;
            }
        }
        broadcast  = 1;
        generation = b->generation;
        b->count      = 0;
        b->threshold  = 0;
        b->generation = generation + 1;
        memset(b->arrived_map, 0, sizeof(b->arrived_map));
    }
    pthread_mutex_unlock(&ctx->sync.mu);

    if (!broadcast) return DSM_OK;

    for (uint32_t i = 0; i < nrelease; i++) {
        uint32_t req = sync_new_req(ctx);
        if (sync_deliver_barrier_go(ctx, release[i], id, generation, req) != DSM_OK) {
            DSM_LOG_WARN("No se pudo difundir BARRIER_GO al slot %u", release[i]);
        }
    }
    /* El custodio tambien participa: su espera local se completa aqui, igual
     * que la de cualquier otro participante de la ronda cerrada. */
    sync_pending_wake_barrier(ctx, id, generation + 1);
    return DSM_OK;
}

int sync_barrier(dsm_ctx_t *ctx, uint32_t barrier_id, uint32_t n)
{
    uint32_t self = ctx->memb.self_slot;
    uint32_t home = ring_home_of(ctx, barrier_id ^ SYNC_BARRIER_DOMAIN);
    uint32_t timeout_ms = sync_timeout_ms(ctx);
    int rc;

    if (n == 0) return DSM_ERR_INVALID;
    if (self == DSM_SLOT_NONE) return DSM_ERR_NOT_INIT;

    dsm_sync_pending_t *p = sync_pending_add(ctx, DSM_SYNC_WAIT_BARRIER,
                                             barrier_id);
    if (!p) return DSM_ERR_NO_SPACE;

    uint32_t min_gen = (p->gen > 0u) ? (p->gen - 1u) : 0u;
    if (home == self) {
        rc = sync_barrier_arrive(ctx, barrier_id, n, self, min_gen);
    } else {
        rc = sync_send_barrier_arrive(ctx, home, barrier_id, n, p->req_id,
                                      min_gen);
    }

    if (rc != DSM_OK) {
        sync_pending_release(ctx, p);
        return rc;
    }

    rc = sync_pending_wait(ctx, p, timeout_ms);
    sync_pending_release(ctx, p);
    return rc;
}

/* --- Manejadores de mensajes --- */

void sync_on_lock_req(dsm_ctx_t *ctx, const dsm_msg_t *m)
{
    uint32_t id  = m->hdr.page_id;
    uint32_t src = m->hdr.src_slot;
    uint32_t req = m->hdr.req_id;
    uint32_t dst = DSM_SLOT_NONE;

    if (src >= MAX_NODES) return;

    pthread_mutex_lock(&ctx->sync.mu);
    dsm_lock_dir_t *e = sync_lock_slot(ctx, id, 1);
    if (!e) {
        pthread_mutex_unlock(&ctx->sync.mu);
        (void)net_send_nack(ctx, src, req, DSM_ST_NO_SPACE);
        return;
    }
    /* Si la migración ya registró (src, req) desde LOCK_STATE, un LOCK_REQ
     * retrasado del mismo par no debe duplicar la entrada en la cola. */
    if ((e->owner_slot == src && e->owner_req == req) ||
        sync_lock_queue_has(e, src, req)) {
        pthread_mutex_unlock(&ctx->sync.mu);
        return;
    }
    if (e->owner_slot == DSM_SLOT_NONE && e->count == 0 &&
        !ctx->sync.migrate_active) {
        e->owner_slot = src;
        e->owner_req  = req;
        dst = src;
    } else if (!sync_lock_queue_push(e, src, req)) {
        pthread_mutex_unlock(&ctx->sync.mu);
        (void)net_send_nack(ctx, src, req, DSM_ST_BUSY);
        return;
    }
    pthread_mutex_unlock(&ctx->sync.mu);

    if (dst != DSM_SLOT_NONE &&
        sync_deliver_grant(ctx, dst, id, req) != DSM_OK) {
        pthread_mutex_lock(&ctx->sync.mu);
        if (e->owner_slot == dst && e->owner_req == req) {
            e->owner_slot = DSM_SLOT_NONE;
            e->owner_req  = 0;
        }
        pthread_mutex_unlock(&ctx->sync.mu);
        sync_lock_handoff(ctx, e);
    }
}

void sync_on_lock_grant(dsm_ctx_t *ctx, const dsm_msg_t *m)
{
    uint32_t id  = m->hdr.page_id;
    uint32_t src = m->hdr.src_slot;
    uint32_t req = m->hdr.req_id;

    if (src >= MAX_NODES || src == ctx->memb.self_slot) return;
    /* Una concesion emitida por el custodio caído antes de la migración no
     * puede reclamar la propiedad reconstruida por el nuevo. */
    if (sync_epoch_stale(ctx, m->hdr.epoch)) return;

    /* Se acusa siempre para que el custodio deje de reenviar la concesion. */
    sync_send_lock_ack(ctx, src, id, req);

    /* Un grant duplicado cuyo acuse se perdio encuentra al solicitante ya
     * despertado y con la propiedad registrada. Devolverlo aqui liberaria en
     * el custodio un cerrojo que este nodo todavia sostiene. */
    pthread_mutex_lock(&ctx->sync.mu);
    int held = (sync_held_find_req(ctx, id, req) != NULL);
    pthread_mutex_unlock(&ctx->sync.mu);

    if (!held) {
        /* Concesion huerfana: sin propiedad local ni peticion pendiente. */
        (void)sync_send_lock_rel(ctx, src, id, req);
    }
}

void sync_on_lock_rel(dsm_ctx_t *ctx, const dsm_msg_t *m)
{
    uint32_t id  = m->hdr.page_id;
    uint32_t src = m->hdr.src_slot;
    uint32_t req = m->hdr.req_id;
    int released = 0;

    if (src >= MAX_NODES) return;
    if (m->hdr.flags & DSM_FLAG_PROBE) {
        sync_pending_wake_req(ctx, req, DSM_OK);
        return;
    }

    pthread_mutex_lock(&ctx->sync.mu);
    dsm_lock_dir_t *e = sync_lock_slot(ctx, id, 0);
    if (e) {
        if (e->owner_slot == src && e->owner_req == req) {
            e->owner_slot = DSM_SLOT_NONE;
            e->owner_req  = 0;
            released = 1;
        } else {
            sync_lock_queue_remove(e, src, req);
        }
    }
    pthread_mutex_unlock(&ctx->sync.mu);

    if (e && released) {
        sync_lock_handoff(ctx, e);
    }
}

void sync_on_barrier_arrive(dsm_ctx_t *ctx, const dsm_msg_t *m)
{
    if (!m->payload || m->hdr.payload_len < 8) return;

    uint32_t n_net, gen_net;
    memcpy(&n_net, m->payload, 4);
    memcpy(&gen_net, (const uint8_t *)m->payload + 4, 4);
    uint32_t n = ntohl(n_net);
    uint32_t min_gen = ntohl(gen_net);

    int rc = sync_barrier_arrive(ctx, m->hdr.page_id, n, m->hdr.src_slot,
                                 min_gen);
    if (rc != DSM_OK && m->hdr.src_slot < MAX_NODES) {
        uint16_t status = (rc == DSM_ERR_INVALID) ? DSM_ST_INVALID
                                                  : DSM_ST_BAD_STATE;
        (void)net_send_nack(ctx, m->hdr.src_slot, m->hdr.req_id, status);
    }
}

/* El NACK del custodio llega por la ruta de respuestas sin pending de red: la
 * espera de la barrera vive en esta tabla y se despierta aquí con el error.
 * Devuelve verdadero solo si el NACK correspondía a una espera local, para que
 * el worker no registre un aviso espurio por un rechazo ya consumido. */
bool sync_on_barrier_nack(dsm_ctx_t *ctx, const dsm_msg_t *m)
{
    if (m->hdr.status != DSM_ST_INVALID && m->hdr.status != DSM_ST_BAD_STATE) {
        return false;
    }
    return sync_pending_wake_req(ctx, m->hdr.req_id, DSM_ERR_INVALID);
}

void sync_on_barrier_go(dsm_ctx_t *ctx, const dsm_msg_t *m)
{
    uint32_t gen = 0;

    if (m->payload && m->hdr.payload_len >= 4) {
        uint32_t gen_net;
        memcpy(&gen_net, m->payload, 4);
        gen = ntohl(gen_net);
    }

    if (m->hdr.flags & DSM_FLAG_PROBE) {
        sync_pending_wake_req(ctx, m->hdr.req_id, DSM_OK);
        return;
    }

    (void)sync_send_barrier_go(ctx, m->hdr.src_slot, m->hdr.page_id, gen,
                               m->hdr.req_id, DSM_FLAG_PROBE);
    /* El aviso corresponde a la ronda 'gen': libera a los participantes que
     * esperan una generacion anterior y deja intactas las esperas posteriores. */
    sync_pending_wake_barrier(ctx, m->hdr.page_id, gen + 1);
}

void sync_ack_received(dsm_ctx_t *ctx, uint32_t req_id)
{
    sync_pending_wake_req(ctx, req_id, DSM_OK);
}

/* --- Reasignación tras una baja --- */

static bool sync_map_has(const uint8_t *map, uint32_t slot)
{
    return slot < MAX_NODES &&
           (map[slot / 8u] & (uint8_t)(1u << (slot % 8u))) != 0;
}

/* Cierra la migración cuando han informado todos los nodos vivos o cuando
 * vence el plazo de recogida. Los cerrojos cuyo dueño era alguno de los nodos
 * caídos quedan libres; el resto conserva su propiedad y su cola. La decisión
 * de cerrar y el estado que se copia se toman bajo sync.mu, y la vista de la
 * membresía bajo su propio cerrojo de lectura. */
static void sync_migrate_finalize(dsm_ctx_t *ctx)
{
    uint8_t dead_map[MAX_NODES / 8];
    uint32_t dead_last;
    uint64_t epoch;

    pthread_mutex_lock(&ctx->sync.mu);
    if (!ctx->sync.migrate_active) {
        pthread_mutex_unlock(&ctx->sync.mu);
        return;
    }
    if (ctx->sync.migrate_nreport < ctx->sync.migrate_nexpect &&
        mono_ms() < ctx->sync.migrate_deadline_ms) {
        pthread_mutex_unlock(&ctx->sync.mu);
        return;
    }
    ctx->sync.migrate_active = 0;
    ctx->sync.migrate_nreport = 0;
    memcpy(dead_map, ctx->sync.migrate_dead_map, sizeof(dead_map));
    dead_last = ctx->sync.migrate_dead;
    epoch     = ctx->sync.migrate_epoch;
    pthread_mutex_unlock(&ctx->sync.mu);

    DSM_LOG_INFO("Migración %lu cerrada en el slot %u: última baja %u",
                 (unsigned long)epoch, ctx->memb.self_slot, dead_last);

    uint8_t present[MAX_NODES / 8];
    pthread_rwlock_rdlock(&ctx->memb.rw);
    memcpy(present, ctx->memb.present, sizeof(present));
    pthread_rwlock_unlock(&ctx->memb.rw);

    dsm_lock_dir_t *handoff[DSM_LOCK_SLOTS];
    uint32_t nhandoff = 0;

    pthread_mutex_lock(&ctx->sync.mu);
    for (uint32_t i = 0; i < DSM_LOCK_SLOTS; i++) {
        dsm_lock_dir_t *e = &ctx->sync.locks[i];
        if (!e->used) continue;
        uint32_t owner = e->owner_slot;
        if (owner != DSM_SLOT_NONE &&
            (sync_map_has(dead_map, owner) ||
             !sync_map_has(present, owner))) {
            e->owner_slot = DSM_SLOT_NONE;
            e->owner_req  = 0;
        }
        handoff[nhandoff++] = e;
    }
    pthread_mutex_unlock(&ctx->sync.mu);

    for (uint32_t i = 0; i < nhandoff; i++) {
        sync_lock_handoff(ctx, handoff[i]);
    }
}

/* Incorpora al directorio local los datos que un nodo informa de sus cerrojos.
 * Cada registro se enruta al custodio vigente según el anillo ya actualizado. */
static void sync_apply_state(dsm_ctx_t *ctx, uint32_t reporter, uint64_t epoch,
                             uint32_t dead_slot, const lock_state_rec_t *recs,
                             uint32_t count)
{
    if (reporter >= MAX_NODES || reporter == dead_slot) return;

    pthread_mutex_lock(&ctx->sync.mu);
    bool reporter_dead = sync_map_has(ctx->sync.migrate_dead_map, reporter);
    pthread_mutex_unlock(&ctx->sync.mu);
    if (reporter_dead) return;

    for (uint32_t i = 0; i < count; i++) {
        if (recs[i].lock_id == 0 || recs[i].req_id == 0) continue;
        if (ring_home_of(ctx, recs[i].lock_id) != ctx->memb.self_slot) continue;

        pthread_mutex_lock(&ctx->sync.mu);
        dsm_lock_dir_t *e = sync_lock_slot(ctx, recs[i].lock_id, 1);
        if (e) {
            if (recs[i].owner) {
                if (e->owner_slot == DSM_SLOT_NONE ||
                    (e->owner_slot == reporter &&
                     (e->owner_req == 0 || e->owner_req == recs[i].req_id))) {
                    e->owner_slot = reporter;
                    e->owner_req  = recs[i].req_id;
                    sync_lock_queue_remove(e, reporter, recs[i].req_id);
                }
            } else if (!(e->owner_slot == reporter &&
                         e->owner_req == recs[i].req_id) &&
                       !sync_lock_queue_has(e, reporter, recs[i].req_id)) {
                (void)sync_lock_queue_push(e, reporter, recs[i].req_id);
            }
            e->epoch = epoch;
        }
        pthread_mutex_unlock(&ctx->sync.mu);
    }
}

typedef struct {
    uint32_t lock_id;
    uint32_t req_id;
    uint8_t  owner;
} sync_state_raw_t;

/* Recoge la propiedad local, las peticiones remotas en vuelo y las esperas
 * locales, y las entrega al custodio que corresponda a cada cerrojo. */
static void sync_collect_state(dsm_ctx_t *ctx, uint64_t epoch,
                               uint32_t dead_slot)
{
    sync_state_raw_t raw[DSM_LOCK_STATE_MAX_RECS];
    uint32_t nraw = 0;

    pthread_mutex_lock(&ctx->sync.mu);
    for (uint32_t i = 0; i < DSM_MAX_HELD && nraw < DSM_LOCK_STATE_MAX_RECS; i++) {
        dsm_sync_held_t *h = &ctx->sync.held[i];
        if (!h->active) continue;
        raw[nraw].lock_id = h->lock_id;
        raw[nraw].req_id  = h->req_id;
        raw[nraw].owner   = 1;
        nraw++;
    }
    for (uint32_t i = 0; i < DSM_SYNC_REMOTE_WAIT && nraw < DSM_LOCK_STATE_MAX_RECS; i++) {
        dsm_sync_remote_wait_t *w = &ctx->sync.remote_wait[i];
        if (!w->active) continue;
        raw[nraw].lock_id = w->lock_id;
        raw[nraw].req_id  = w->req_id;
        raw[nraw].owner   = 0;
        nraw++;
    }
    for (uint32_t i = 0; i < DSM_SYNC_PENDING && nraw < DSM_LOCK_STATE_MAX_RECS; i++) {
        dsm_sync_pending_t *p = &ctx->sync.pending[i];
        if (!p->active || p->done || p->kind != DSM_SYNC_WAIT_LOCK) continue;
        raw[nraw].lock_id = p->key;
        raw[nraw].req_id  = p->req_id;
        raw[nraw].owner   = 0;
        nraw++;
    }
    pthread_mutex_unlock(&ctx->sync.mu);

    uint32_t homes[DSM_LOCK_STATE_MAX_RECS];
    for (uint32_t i = 0; i < nraw; i++) {
        homes[i] = ring_home_of(ctx, raw[i].lock_id);
    }

    /* Todo nodo vivo envía exactamente un LOCK_STATE, aunque no tenga nada que
     * informar, para evitar que la migración agote el plazo completo esperando
     * un informe ausente. */
    uint32_t targets[MAX_NODES];
    uint32_t ntargets = 0;
    uint32_t self = ctx->memb.self_slot;
    if (self < MAX_NODES) targets[ntargets++] = self;

    pthread_rwlock_rdlock(&ctx->memb.rw);
    for (uint32_t s = 0; s < MAX_NODES; s++) {
        if (s == self) continue;
        if (!membership_slot_present(ctx, s)) continue;
        if (ctx->memb.nodes[s].state == DSM_NODE_DEAD) continue;
        targets[ntargets++] = s;
    }
    pthread_rwlock_unlock(&ctx->memb.rw);

    for (uint32_t t = 0; t < ntargets; t++) {
        uint32_t home = targets[t];
        lock_state_rec_t recs[DSM_LOCK_STATE_MAX_RECS];
        uint32_t count = 0;

        for (uint32_t j = 0; j < nraw; j++) {
            if (homes[j] != home) continue;
            recs[count].lock_id = raw[j].lock_id;
            recs[count].req_id  = raw[j].req_id;
            recs[count].owner   = raw[j].owner;
            memset(recs[count].reserved, 0, sizeof(recs[count].reserved));
            count++;
        }

        if (home == self) {
            sync_apply_state(ctx, self, epoch, dead_slot, recs, count);
            continue;
        }

        size_t len = DSM_LOCK_STATE_HDR_LEN +
                     (size_t)count * DSM_LOCK_STATE_REC_LEN;
        uint8_t *buf = malloc(len);
        if (!buf) continue;
        lock_state_wire_t st;
        st.epoch     = epoch;
        st.dead_slot = dead_slot;
        st.slot      = (uint8_t)self;
        st.count     = count;
        (void)dsm_pack_lock_state(&st, recs, buf);

        msg_header_t hdr;
        memset(&hdr, 0, sizeof(hdr));
        hdr.magic         = DSM_MAGIC;
        hdr.cluster_id    = ctx->cfg.cluster_id;
        hdr.proto_version = DSM_PROTO_VERSION;
        hdr.type          = MSG_LOCK_STATE;
        hdr.src_slot      = self;
        hdr.dst_slot      = home;
        hdr.epoch         = epoch;
        hdr.payload_len   = (uint32_t)len;

        (void)sync_send_msg(ctx, home, &hdr, buf);
        free(buf);
    }
}

/* Difunde la baja y reconstruye el estado de los cerrojos. El detector aplica
 * su propia información en local; el resto de nodos responde con LOCK_STATE a
 * los custodios que el anillo determine para cada cerrojo. */
void sync_on_lock_migrate(dsm_ctx_t *ctx, const dsm_msg_t *m)
{
    lock_migrate_wire_t mig;

    if (m->hdr.flags & DSM_FLAG_PROBE) {
        pthread_mutex_lock(&ctx->sync.mu);
        ctx->sync.migrate_tick_queued = 0;
        pthread_mutex_unlock(&ctx->sync.mu);
        sync_migrate_finalize(ctx);
        return;
    }
    if (!m->payload || m->hdr.payload_len != DSM_LOCK_MIGRATE_WIRE_LEN) return;
    dsm_unpack_lock_migrate(m->payload, &mig);
    if (mig.dead_slot >= MAX_NODES || mig.dead_slot == ctx->memb.self_slot) return;

    pthread_mutex_lock(&ctx->sync.mu);
    DSM_LOG_INFO("LOCK_MIGRATE en slot %u: época %lu, muerto %u, propia %lu",
                 ctx->memb.self_slot, (unsigned long)mig.epoch, mig.dead_slot,
                 (unsigned long)ctx->sync.migrate_epoch);
    if (mig.epoch < ctx->sync.migrate_epoch) {
        pthread_mutex_unlock(&ctx->sync.mu);
        return;
    }
    if (mig.epoch == ctx->sync.migrate_epoch &&
        sync_map_has(ctx->sync.migrate_dead_map, mig.dead_slot)) {
        pthread_mutex_unlock(&ctx->sync.mu);
        return; /* baja duplicada de la misma migración */
    }
    if (mig.epoch > ctx->sync.migrate_epoch) {
        ctx->sync.migrate_epoch = mig.epoch;
        ctx->sync.epoch         = mig.epoch;
        memset(ctx->sync.migrate_dead_map, 0,
               sizeof(ctx->sync.migrate_dead_map));
    }
    ctx->sync.migrate_dead_map[mig.dead_slot / 8u] |=
        (uint8_t)(1u << (mig.dead_slot % 8u));
    ctx->sync.migrate_dead   = mig.dead_slot;
    ctx->sync.migrate_active = 1;
    ctx->sync.migrate_tick_queued = 0;
    ctx->sync.migrate_nreport = 0;
    ctx->sync.migrate_nexpect = MAX_NODES;
    ctx->sync.migrate_deadline_ms = mono_ms() + SYNC_MIGRATE_COLLECT_MS;
    memset(ctx->sync.migrate_reported, 0, sizeof(ctx->sync.migrate_reported));
    pthread_mutex_unlock(&ctx->sync.mu);

    sync_mark_dead(ctx, mig.dead_slot);

    uint32_t nexpect = 0;
    pthread_rwlock_rdlock(&ctx->memb.rw);
    for (uint32_t s = 0; s < MAX_NODES; s++) {
        if (membership_slot_present(ctx, s)) nexpect++;
    }
    pthread_rwlock_unlock(&ctx->memb.rw);

    uint32_t self = ctx->memb.self_slot;
    pthread_mutex_lock(&ctx->sync.mu);
    ctx->sync.migrate_nexpect = nexpect;
    pthread_mutex_unlock(&ctx->sync.mu);

    sync_collect_state(ctx, mig.epoch, mig.dead_slot);

    /* El nodo local se marca como reportado después de aplicar su propio estado
     * para impedir que otro worker cierre la migración antes de tiempo. */
    pthread_mutex_lock(&ctx->sync.mu);
    if (self < MAX_NODES && ctx->sync.migrate_active &&
        ctx->sync.migrate_epoch == mig.epoch) {
        uint32_t byte = self / 8u;
        uint8_t  bit  = (uint8_t)(1u << (self % 8u));
        if ((ctx->sync.migrate_reported[byte] & bit) == 0) {
            ctx->sync.migrate_reported[byte] |= bit;
            ctx->sync.migrate_nreport++;
        }
    }
    pthread_mutex_unlock(&ctx->sync.mu);

    sync_migrate_finalize(ctx);
}

void sync_on_lock_state(dsm_ctx_t *ctx, const dsm_msg_t *m)
{
    lock_state_wire_t st;
    lock_state_rec_t recs[DSM_LOCK_STATE_MAX_RECS];

    if (!m->payload ||
        dsm_unpack_lock_state(m->payload, m->hdr.payload_len, &st, recs) != DSM_OK) {
        return;
    }
    DSM_LOG_INFO("LOCK_STATE en slot %u: de %u, época %lu, registros %u",
                 ctx->memb.self_slot, st.slot, (unsigned long)st.epoch,
                 st.count);
    if (st.dead_slot >= MAX_NODES || st.slot >= MAX_NODES ||
        st.slot == st.dead_slot) {
        return;
    }

    pthread_mutex_lock(&ctx->sync.mu);
    uint64_t current_epoch = ctx->sync.migrate_epoch;
    bool known_dead = sync_map_has(ctx->sync.migrate_dead_map, st.dead_slot);
    pthread_mutex_unlock(&ctx->sync.mu);

    if (st.epoch < current_epoch) return;

    if (st.epoch > current_epoch ||
        (st.epoch == current_epoch && !known_dead)) {
        /* Un STATE puede adelantarse a su MIGRATE, o traer una segunda baja
         * con la misma época. Se usa como disparador para incorporarla en
         * lugar de descartarla. */
        uint8_t buf[DSM_LOCK_MIGRATE_WIRE_LEN];
        lock_migrate_wire_t mig = { .epoch = st.epoch, .dead_slot = st.dead_slot };
        (void)dsm_pack_lock_migrate(&mig, buf);
        dsm_msg_t trigger = *m;
        trigger.hdr.type        = MSG_LOCK_MIGRATE;
        trigger.hdr.payload_len = sizeof(buf);
        trigger.payload         = buf;
        sync_on_lock_migrate(ctx, &trigger);
    }

    sync_apply_state(ctx, st.slot, st.epoch, st.dead_slot, recs, st.count);

    pthread_mutex_lock(&ctx->sync.mu);
    if (ctx->sync.migrate_active && st.epoch == ctx->sync.migrate_epoch) {
        uint32_t byte = st.slot / 8u;
        uint8_t bit = (uint8_t)(1u << (st.slot % 8u));
        if ((ctx->sync.migrate_reported[byte] & bit) == 0) {
            ctx->sync.migrate_reported[byte] |= bit;
            ctx->sync.migrate_nreport++;
        }
    }
    pthread_mutex_unlock(&ctx->sync.mu);

    sync_migrate_finalize(ctx);
}

void sync_on_node_down(dsm_ctx_t *ctx, uint32_t slot)
{
    if (!ctx || slot >= MAX_NODES || slot == ctx->memb.self_slot) return;

    /* La época se deriva de la membresía y de la última migración conocida:
     * dos detectores distintos pueden anunciar la misma baja con el mismo
     * número, y el mapa de muertos evita descartar la segunda. */
    uint64_t memb_epoch;
    pthread_rwlock_rdlock(&ctx->memb.rw);
    memb_epoch = atomic_load(&ctx->memb.epoch);
    pthread_rwlock_unlock(&ctx->memb.rw);

    uint64_t epoch;
    pthread_mutex_lock(&ctx->sync.mu);
    uint64_t base = (memb_epoch > ctx->sync.epoch) ? memb_epoch
                                                   : ctx->sync.epoch;
    epoch = base + 1u;
    ctx->sync.epoch = epoch;
    pthread_mutex_unlock(&ctx->sync.mu);

    uint8_t payload[DSM_LOCK_MIGRATE_WIRE_LEN];
    lock_migrate_wire_t mig = { .epoch = epoch, .dead_slot = slot };
    (void)dsm_pack_lock_migrate(&mig, payload);

    msg_header_t hdr;
    memset(&hdr, 0, sizeof(hdr));
    hdr.magic         = DSM_MAGIC;
    hdr.cluster_id    = ctx->cfg.cluster_id;
    hdr.proto_version = DSM_PROTO_VERSION;
    hdr.type          = MSG_LOCK_MIGRATE;
    hdr.src_slot      = ctx->memb.self_slot;
    hdr.dst_slot      = slot;
    hdr.epoch         = epoch;
    hdr.payload_len   = sizeof(payload);

    uint32_t targets[MAX_NODES];
    uint32_t ntargets = 0;
    pthread_rwlock_rdlock(&ctx->memb.rw);
    for (uint32_t s = 0; s < MAX_NODES; s++) {
        if (s != slot && s != ctx->memb.self_slot && membership_slot_present(ctx, s)) {
            targets[ntargets++] = s;
        }
    }
    pthread_rwlock_unlock(&ctx->memb.rw);

    for (uint32_t i = 0; i < ntargets; i++) {
        hdr.dst_slot = targets[i];
        (void)sync_send_msg(ctx, targets[i], &hdr, payload);
    }

    dsm_msg_t local = { .hdr = hdr, .payload = payload };
    local.hdr.dst_slot = ctx->memb.self_slot;
    sync_on_lock_migrate(ctx, &local);
}

/* --- Ciclo de vida --- */

int sync_init(dsm_ctx_t *ctx)
{
    memset(&ctx->sync, 0, sizeof(ctx->sync));
    if (pthread_mutex_init(&ctx->sync.mu, NULL) != 0) {
        return DSM_ERR_MEM;
    }
    for (int i = 0; i < DSM_LOCK_SLOTS; i++) {
        ctx->sync.locks[i].owner_slot = DSM_SLOT_NONE;
    }
    for (int i = 0; i < DSM_SYNC_PENDING; i++) {
        if (sem_init(&ctx->sync.pending[i].sem, 0, 0) != 0) {
            for (int j = 0; j < i; j++) {
                sem_destroy(&ctx->sync.pending[j].sem);
            }
            pthread_mutex_destroy(&ctx->sync.mu);
            return DSM_ERR_MEM;
        }
    }
    return DSM_OK;
}

void sync_destroy(dsm_ctx_t *ctx)
{
    for (int i = 0; i < DSM_SYNC_PENDING; i++) {
        sem_destroy(&ctx->sync.pending[i].sem);
    }
    pthread_mutex_destroy(&ctx->sync.mu);
}
