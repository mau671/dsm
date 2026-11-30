#include "test.h"
#include "dsm_internal.h"
#include "dsm.h"
#include "mem.h"
#include "msi.h"
#include "ring.h"

#include <pthread.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#define PAGE_BYTES 4096u
#define VIEW_PAGES 16u

typedef struct {
    dsm_ctx_t  *ctx;
    dsm_msg_t   msg;
} busy_thread_t;

static dsm_ctx_t *ctx_create(void)
{
    dsm_ctx_t *ctx = dsm_ctx_create_test();
    if (!ctx) return NULL;

    ctx->cfg.page_size = PAGE_BYTES;
    ctx->cfg.view_size = (uint64_t)VIEW_PAGES * PAGE_BYTES;
    ctx->cfg.node_mem = (uint64_t)8 * PAGE_BYTES;
    ctx->cfg.home_slack_permille = 1250;
    ctx->cfg.base_addr = 0x200000000000ULL;
    ctx->cfg.base_addr_tsan = 0x4000000000ULL;
    ctx->cfg.page_lock_stripes = 8;
    ctx->cfg.cluster_id = 0x534F3031u;
    ctx->cfg.request_timeout_ms = 100;
    ctx->cfg.request_retries = 1;

    if (dsm_mem_init(&ctx->mem, &ctx->cfg) != DSM_OK) {
        free(ctx);
        return NULL;
    }
    if (msi_init(ctx) != DSM_OK) {
        dsm_mem_destroy(&ctx->mem);
        free(ctx);
        return NULL;
    }

    pthread_rwlock_wrlock(&ctx->memb.rw);
    ctx->memb.self_slot = 0;
    pthread_rwlock_unlock(&ctx->memb.rw);
    membership_add_self(ctx);
    if (ring_build(&ctx->ring, &ctx->memb) != DSM_OK) {
        msi_destroy(ctx);
        dsm_mem_destroy(&ctx->mem);
        membership_destroy(ctx);
        net_destroy(ctx);
        free(ctx);
        return NULL;
    }

    dsm_ctx_install_test(ctx);
    return ctx;
}

static void ctx_destroy(dsm_ctx_t *ctx)
{
    dsm_ctx_reset();
    msi_destroy(ctx);
    dsm_mem_destroy(&ctx->mem);
    ring_free(&ctx->ring);
    membership_destroy(ctx);
    net_destroy(ctx);
    free(ctx);
}

static dsm_msg_t page_request(uint32_t page)
{
    dsm_msg_t msg;
    memset(&msg, 0, sizeof(msg));
    msg.hdr.magic = DSM_MAGIC;
    msg.hdr.cluster_id = 0x534F3031u;
    msg.hdr.proto_version = DSM_PROTO_VERSION;
    msg.hdr.type = MSG_PAGE_REQUEST;
    msg.hdr.src_slot = 0;
    msg.hdr.dst_slot = 0;
    msg.hdr.page_id = page;
    msg.hdr.access = DSM_ACCESS_READ;
    msg.hdr.payload_len = 0;
    return msg;
}

static void *first_request(void *arg)
{
    busy_thread_t *t = (busy_thread_t *)arg;
    msi_home_handle_request(t->ctx, &t->msg);
    return NULL;
}

static int run_busy_case(bool fail)
{
    dsm_ctx_t *ctx = ctx_create();
    if (!ctx) return -1;

    uint32_t page = 0;
    ctx->msi.dir[page].busy = 0;
    msi_test_busy_hook_config(page, fail);

    busy_thread_t first;
    first.ctx = ctx;
    first.msg = page_request(page);

    pthread_t thread;
    if (pthread_create(&thread, NULL, first_request, &first) != 0) {
        ctx_destroy(ctx);
        return -1;
    }

    msi_test_busy_hook_wait_entered();
    CHECK(ctx->msi.dir[page].busy == 1);

    dsm_msg_t second = page_request(page);
    msi_home_handle_request(ctx, &second);
    CHECK(msi_test_busy_hook_second_seen());

    msi_test_busy_hook_release();
    if (pthread_join(thread, NULL) != 0) {
        CHECK(ctx->msi.dir[page].busy == 0);
        ctx_destroy(ctx);
        return -1;
    }
    CHECK(ctx->msi.dir[page].busy == 0);

    ctx_destroy(ctx);
    return 0;
}

static int test_busy_success(void)
{
    return run_busy_case(false);
}

static int test_busy_failure(void)
{
    return run_busy_case(true);
}

static void add_owner_node(dsm_ctx_t *ctx, uint32_t slot)
{
    pthread_rwlock_wrlock(&ctx->memb.rw);
    ctx->memb.present[slot / 8] |= (uint8_t)(1u << (slot % 8));
    ctx->memb.nodes[slot].slot = slot;
    ctx->memb.nodes[slot].state = DSM_NODE_ALIVE;
    ctx->memb.nodes[slot].mem_pages = 0u;
    ctx->memb.nodes[slot].is_client = 1u;
    ctx->memb.nodes[slot].incarnation = 1;
    memset(ctx->memb.nodes[slot].uuid, (int)(slot + 1), 16);
    pthread_rwlock_unlock(&ctx->memb.rw);
}

static dsm_msg_t ghost_request(uint32_t requester, uint32_t page, bool write)
{
    dsm_msg_t msg;
    memset(&msg, 0, sizeof(msg));
    msg.hdr.magic = DSM_MAGIC;
    msg.hdr.cluster_id = 0x534F3031u;
    msg.hdr.proto_version = DSM_PROTO_VERSION;
    msg.hdr.type = MSG_PAGE_REQUEST;
    msg.hdr.src_slot = requester;
    msg.hdr.dst_slot = 0;
    msg.hdr.page_id = page;
    msg.hdr.access = write ? DSM_ACCESS_WRITE : DSM_ACCESS_READ;
    return msg;
}

static int test_owner_fantasma_reintenta(void)
{
    dsm_ctx_t *ctx = ctx_create();
    if (!ctx) return -1;
    add_owner_node(ctx, 1);

    uint32_t page = 0;
    uint8_t pattern[PAGE_BYTES];
    memset(pattern, 0x5Au, sizeof(pattern));
    if (dsm_mem_backing_store(&ctx->mem, page, pattern) != DSM_OK) {
        ctx_destroy(ctx);
        return -1;
    }

    ctx->msi.dir[page].busy = 0;
    ctx->msi.dir[page].state = DSM_DIR_MODIFIED;
    ctx->msi.dir[page].owner = 1;
    memset(ctx->msi.dir[page].copyset, 0, sizeof(ctx->msi.dir[page].copyset));
    ctx->msi.dir[page].copyset[1 / 8] |= (uint8_t)(1u << (1 % 8));
    msi_test_downgrade_reset();

    dsm_msg_t msg = ghost_request(1, page, false);
    msi_home_handle_request(ctx, &msg);

    CHECK(msi_test_downgrade_calls() == 0);
    CHECK(ctx->msi.dir[page].busy == 0);
    CHECK(ctx->msi.dir[page].state == DSM_DIR_SHARED);
    CHECK(ctx->msi.dir[page].owner == DSM_SLOT_NONE);
    CHECK((ctx->msi.dir[page].copyset[1 / 8] &
           (uint8_t)(1u << (1 % 8))) != 0);
    ctx_destroy(ctx);
    return 0;
}

static int test_owner_i_recupera_desde_respaldo(void)
{
    dsm_ctx_t *ctx = ctx_create();
    if (!ctx) return -1;
    add_owner_node(ctx, 1);

    uint32_t page = 1;
    uint8_t pattern[PAGE_BYTES];
    memset(pattern, 0xA5u, sizeof(pattern));
    if (dsm_mem_backing_store(&ctx->mem, page, pattern) != DSM_OK) {
        ctx_destroy(ctx);
        return -1;
    }

    ctx->msi.dir[page].busy = 0;
    ctx->msi.dir[page].state = DSM_DIR_MODIFIED;
    ctx->msi.dir[page].owner = 1;
    memset(ctx->msi.dir[page].copyset, 0, sizeof(ctx->msi.dir[page].copyset));
    ctx->msi.dir[page].copyset[1 / 8] |= (uint8_t)(1u << (1 % 8));
    msi_test_downgrade_config(DSM_ST_BAD_STATE);

    dsm_msg_t msg = ghost_request(2, page, false);
    msi_home_handle_request(ctx, &msg);

    CHECK(msi_test_downgrade_calls() == 1);
    CHECK(ctx->msi.dir[page].busy == 0);
    CHECK(ctx->msi.dir[page].state == DSM_DIR_SHARED);
    CHECK(ctx->msi.dir[page].owner == DSM_SLOT_NONE);
    CHECK((ctx->msi.dir[page].copyset[2 / 8] &
           (uint8_t)(1u << (2 % 8))) != 0);
    CHECK((ctx->msi.dir[page].copyset[1 / 8] &
           (uint8_t)(1u << (1 % 8))) == 0);
    msi_test_downgrade_reset();
    ctx_destroy(ctx);
    return 0;
}

static int test_owner_pend_recibe_busy(void)
{
    dsm_ctx_t *ctx = ctx_create();
    if (!ctx) return -1;
    add_owner_node(ctx, 1);

    uint32_t page = 2;
    ctx->msi.dir[page].busy = 0;
    ctx->msi.dir[page].state = DSM_DIR_MODIFIED;
    ctx->msi.dir[page].owner = 1;
    memset(ctx->msi.dir[page].copyset, 0, sizeof(ctx->msi.dir[page].copyset));
    ctx->msi.dir[page].copyset[1 / 8] |= (uint8_t)(1u << (1 % 8));
    msi_test_downgrade_config(DSM_ST_BUSY);

    dsm_msg_t msg = ghost_request(2, page, false);
    msi_home_handle_request(ctx, &msg);

    CHECK(msi_test_downgrade_calls() == 1);
    CHECK(ctx->msi.dir[page].busy == 0);
    CHECK(ctx->msi.dir[page].state == DSM_DIR_MODIFIED);
    CHECK(ctx->msi.dir[page].owner == 1);
    CHECK((ctx->msi.dir[page].copyset[1 / 8] &
           (uint8_t)(1u << (1 % 8))) != 0);
    msi_test_downgrade_reset();
    ctx_destroy(ctx);
    return 0;
}

static int test_shared_solicitante_no_es_fantasma(void)
{
    dsm_ctx_t *ctx = ctx_create();
    if (!ctx) return -1;

    uint32_t page = 3;
    uint8_t pattern[PAGE_BYTES];
    memset(pattern, 0x3Cu, sizeof(pattern));
    if (dsm_mem_backing_store(&ctx->mem, page, pattern) != DSM_OK) {
        ctx_destroy(ctx);
        return -1;
    }

    ctx->msi.dir[page].busy = 0;
    ctx->msi.dir[page].state = DSM_DIR_SHARED;
    ctx->msi.dir[page].owner = 0;
    memset(ctx->msi.dir[page].copyset, 0, sizeof(ctx->msi.dir[page].copyset));
    ctx->msi.dir[page].copyset[1 / 8] |= (uint8_t)(1u << (1 % 8));
    msi_test_downgrade_reset();

    dsm_msg_t msg = ghost_request(1, page, true);
    msi_home_handle_request(ctx, &msg);

    CHECK(ctx->msi.dir[page].busy == 0);
    CHECK(ctx->msi.dir[page].state == DSM_DIR_MODIFIED);
    CHECK(ctx->msi.dir[page].owner == 1);
    ctx_destroy(ctx);
    return 0;
}

static int test_page_move_rechaza_modificada_y_no_home(void)
{
    dsm_ctx_t *ctx = ctx_create();
    if (!ctx) return -1;

    uint32_t page = 4;
    uint8_t *payload = malloc(PAGE_BYTES);
    REQUIRE(payload != NULL);
    memset(payload, 0x7Au, PAGE_BYTES);

    ctx->msi.dir[page].state = DSM_DIR_MODIFIED;
    ctx->msi.dir[page].owner = 0;
    ctx->msi.dir[page].version = 3;
    ctx->msi.home_map[page] = 0;

    dsm_msg_t move_msg;
    memset(&move_msg, 0, sizeof(move_msg));
    move_msg.hdr.magic = DSM_MAGIC;
    move_msg.hdr.cluster_id = ctx->cfg.cluster_id;
    move_msg.hdr.proto_version = DSM_PROTO_VERSION;
    move_msg.hdr.type = MSG_PAGE_MOVE;
    move_msg.hdr.src_slot = 1;
    move_msg.hdr.page_id = page;
    move_msg.hdr.tseq = 9;
    move_msg.hdr.payload_len = PAGE_BYTES;
    move_msg.hdr.flags = DSM_FLAG_HAS_DATA;
    move_msg.payload = payload;

    msi_on_page_move(ctx, &move_msg);

    CHECK(ctx->msi.dir[page].state == DSM_DIR_MODIFIED);
    CHECK(ctx->msi.dir[page].owner == 0);
    CHECK(ctx->msi.dir[page].version == 3);
    CHECK(ctx->msi.dir[page].busy == 0);
    CHECK(!dsm_mem_backing_has(&ctx->mem, page));

    free(payload);
    ctx_destroy(ctx);
    return 0;
}

static int test_inval_descarta_page_data_misma_tseq(void)
{
    dsm_ctx_t *ctx = ctx_create();
    if (!ctx) return -1;

    uint32_t page = 5;
    uint8_t *payload = malloc(PAGE_BYTES);
    REQUIRE(payload != NULL);
    memset(payload, 0x55u, PAGE_BYTES);

    ctx->mem.local[page].state = DSM_PAGE_IS_PEND;
    ctx->mem.local[page].tseq_seen = 4;

    dsm_msg_t inv;
    memset(&inv, 0, sizeof(inv));
    inv.hdr.magic = DSM_MAGIC;
    inv.hdr.cluster_id = ctx->cfg.cluster_id;
    inv.hdr.proto_version = DSM_PROTO_VERSION;
    inv.hdr.type = MSG_INVALIDATE;
    inv.hdr.src_slot = 0;
    inv.hdr.page_id = page;
    inv.hdr.tseq = 5;
    msi_on_invalidate(ctx, &inv);
    CHECK(ctx->mem.local[page].state == DSM_PAGE_I);
    CHECK(ctx->mem.local[page].tseq_seen == 5);

    ctx->mem.local[page].state = DSM_PAGE_IS_PEND;
    dsm_msg_t pdata;
    memset(&pdata, 0, sizeof(pdata));
    pdata.hdr.magic = DSM_MAGIC;
    pdata.hdr.cluster_id = ctx->cfg.cluster_id;
    pdata.hdr.proto_version = DSM_PROTO_VERSION;
    pdata.hdr.type = MSG_PAGE_DATA;
    pdata.hdr.src_slot = 0;
    pdata.hdr.page_id = page;
    pdata.hdr.tseq = 5;
    pdata.hdr.payload_len = PAGE_BYTES;
    pdata.payload = payload;
    msi_on_page_data(ctx, &pdata);

    CHECK(ctx->mem.local[page].state == DSM_PAGE_I);

    free(payload);
    ctx_destroy(ctx);
    return 0;
}

static int test_release_page_limpia_dir_y_respaldo(void)
{
    dsm_ctx_t *ctx = ctx_create();
    if (!ctx) return -1;

    uint32_t page = 6;
    uint8_t *pattern = malloc(PAGE_BYTES);
    REQUIRE(pattern != NULL);
    memset(pattern, 0x6Bu, PAGE_BYTES);
    REQUIRE(dsm_mem_backing_store(&ctx->mem, page, pattern) == DSM_OK);

    ctx->mem.local[page].state = DSM_PAGE_S;
    ctx->msi.dir[page].state = DSM_DIR_SHARED;
    ctx->msi.dir[page].owner = DSM_SLOT_NONE;
    ctx->msi.dir[page].copyset[0] = 1u;
    ctx->msi.owner_tseq[page] = 0;

    CHECK(msi_release_page(ctx, page) == DSM_OK);
    CHECK(ctx->msi.dir[page].state == DSM_DIR_UNCACHED);
    CHECK(ctx->msi.dir[page].owner == DSM_SLOT_NONE);
    CHECK(ctx->msi.dir[page].busy == 0);
    CHECK(ctx->mem.local[page].state == DSM_PAGE_I);
    CHECK(!dsm_mem_backing_has(&ctx->mem, page));

    free(pattern);
    ctx_destroy(ctx);
    return 0;
}

typedef struct {
    fault_slot_t *slots;
    uint32_t      count;
} fq_prod_arg_t;

static void *fq_producer_thread(void *arg)
{
    fq_prod_arg_t *p = (fq_prod_arg_t *)arg;
    for (uint32_t i = 0; i < p->count; i++) {
        p->slots[i].page = i;
        p->slots[i].done = 0;
        while (!faultq_push(&p->slots[i])) {
            sched_yield();
        }
    }
    return NULL;
}

static int test_faultq_concurrent_push_pop(void)
{
    REQUIRE(faultq_init() == 0);

    enum { NTHREADS = 4, PER_THREAD = 128 };
    fault_slot_t slots[NTHREADS][PER_THREAD];
    memset(slots, 0, sizeof(slots));

    pthread_t th[NTHREADS];
    fq_prod_arg_t args[NTHREADS];
    for (int i = 0; i < NTHREADS; i++) {
        args[i].slots = slots[i];
        args[i].count = PER_THREAD;
        REQUIRE(pthread_create(&th[i], NULL, fq_producer_thread, &args[i]) == 0);
    }

    uint32_t popped = 0;
    uint32_t total = NTHREADS * PER_THREAD;
    while (popped < total) {
        fault_slot_t *s = faultq_pop();
        if (!s) continue;
        s->done = 1;
        popped++;
    }

    for (int i = 0; i < NTHREADS; i++) {
        pthread_join(th[i], NULL);
        for (int j = 0; j < PER_THREAD; j++) {
            CHECK(slots[i][j].done == 1);
        }
    }
    CHECK(faultq_pop() == NULL);

    faultq_destroy();
    return 0;
}

int main(void)
{
    printf("=== Test Suite: Busy serial del directorio MSI ===\n");
    RUN_TEST(test_busy_success);
    RUN_TEST(test_busy_failure);
    RUN_TEST(test_owner_fantasma_reintenta);
    RUN_TEST(test_owner_i_recupera_desde_respaldo);
    RUN_TEST(test_owner_pend_recibe_busy);
    RUN_TEST(test_shared_solicitante_no_es_fantasma);
    RUN_TEST(test_page_move_rechaza_modificada_y_no_home);
    RUN_TEST(test_inval_descarta_page_data_misma_tseq);
    RUN_TEST(test_release_page_limpia_dir_y_respaldo);
    RUN_TEST(test_faultq_concurrent_push_pop);
    printf("%d pruebas ejecutadas, %d fallos\n", g_tests, g_fails);
    return g_fails ? 1 : 0;
}
