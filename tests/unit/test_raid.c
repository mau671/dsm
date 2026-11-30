/* ==============================================================================
 * test_raid.c — Suite de pruebas de la reconstruccion XOR de paridad (src/raid.c).
 *
 * Cobertura: identidad de reconstruccion con perdida de un dato, contradiccion
 * con la reconstruccion que omite la paridad, reconstruccion de la paridad y
 * aplicacion byte a byte sobre una pagina multibyte.
 * ============================================================================== */

#include "test.h"
#include "raid.h"
#include "dsm_internal.h"
#include <string.h>

static int test_rebuild_dato_con_paridad(void)
{
    /* K=2: D1=0xAA, D2=0x55 y P=D1^D2=0xFF. Cae el home de D1. */
    uint8_t p = 0xFFu;
    uint8_t d2 = 0x55u;
    const uint8_t *parts[2] = { &p, &d2 };
    uint8_t out = 0u;

    raid_xor_rebuild(parts, 2u, 1u, &out);

    CHECK(out == 0xAAu);
    CHECK(out != 0x55u);
    return 0;
}

static int test_rebuild_solo_dato_superviviente(void)
{
    /* Sin la paridad el resultado es el dato superviviente, no el perdido. */
    uint8_t d2 = 0x55u;
    const uint8_t *parts[1] = { &d2 };
    uint8_t out = 0xFFu;

    raid_xor_rebuild(parts, 1u, 1u, &out);

    CHECK(out == 0x55u);
    CHECK(out != 0xAAu);
    return 0;
}

static int test_rebuild_paridad_con_datos(void)
{
    uint8_t d1 = 0xAAu;
    uint8_t d2 = 0x55u;
    const uint8_t *parts[2] = { &d1, &d2 };
    uint8_t out = 0u;

    raid_xor_rebuild(parts, 2u, 1u, &out);

    CHECK(out == 0xFFu);
    return 0;
}

static int test_rebuild_pagina_multibyte(void)
{
    /* K=3 con tres bytes por pieza: D1 se recupera de P, D2 y D3. */
    static const uint8_t d1[3] = { 0xAAu, 0x00u, 0xFFu };
    static const uint8_t d2[3] = { 0x55u, 0x12u, 0x0Fu };
    static const uint8_t d3[3] = { 0x0Fu, 0x34u, 0xF0u };
    static uint8_t p[3];
    static uint8_t out[3];

    for (uint32_t b = 0u; b < 3u; b++) {
        p[b] = (uint8_t)(d1[b] ^ d2[b] ^ d3[b]);
    }
    const uint8_t *parts[4] = { p, d2, d3 };

    raid_xor_rebuild(parts, 3u, 3u, out);

    for (uint32_t b = 0u; b < 3u; b++) {
        CHECK(out[b] == d1[b]);
    }
    return 0;
}

static void raid_test_setup_ctx(dsm_ctx_t *ctx, uint32_t alive_nodes)
{
    memset(ctx, 0, sizeof(*ctx));
    ctx->cfg.page_size = 4096u;
    ctx->cfg.view_size = 4096u * 64u;
    ctx->cfg.vnodes_per_mb = 16u;
    ctx->cfg.max_runtime_nodes = MAX_NODES;
    ctx->cfg.request_timeout_ms = 100u;
    ctx->cfg.redundancy = true;
    ctx->mem.page_size = ctx->cfg.page_size;
    ctx->mem.view_size = ctx->cfg.view_size;
    ctx->mem.npages = 64u;
    membership_init(ctx);
    net_init(ctx);
    ctx->memb.self_slot = 0u;
    ctx->memb.epoch = 1u;
    for (uint32_t s = 0; s < alive_nodes; s++) {
        ctx->memb.present[s / 8u] |= (uint8_t)(1u << (s % 8u));
        ctx->memb.nodes[s].slot = s;
        ctx->memb.nodes[s].state = DSM_NODE_ALIVE;
        ctx->memb.nodes[s].mem_pages = 1024u;
        ctx->memb.nodes[s].is_client = 0u;
        for (uint32_t i = 0; i < 16u; i++) {
            ctx->memb.nodes[s].uuid[i] = (uint8_t)(s * 29u + i * 7u + 3u);
        }
    }
}

static void raid_test_teardown_ctx(dsm_ctx_t *ctx)
{
    raid_shutdown(ctx);
    ring_free(&ctx->ring);
    net_destroy(ctx);
    membership_destroy(ctx);
}

static int test_adopt_locked_k(void)
{
    dsm_ctx_t node_ctx;
    raid_test_setup_ctx(&node_ctx, 4u);
    REQUIRE(raid_init(&node_ctx) == DSM_OK);
    CHECK(raid_locked_k(&node_ctx) == 0u);
    CHECK(raid_k_effective(&node_ctx) == 3u);

    /* Tras reservar o escribir, K queda fijado en 3 aunque baje a 3 nodos. */
    raid_lock_k(&node_ctx);
    CHECK(raid_locked_k(&node_ctx) == 3u);
    node_ctx.memb.nodes[3].state = DSM_NODE_DEAD;
    CHECK(raid_reconfigure(&node_ctx) == DSM_OK);
    CHECK(raid_k_effective(&node_ctx) == 3u);

    /* Un cliente/nodo nuevo que ve solo 3 nodos adopta K=3 del WELCOME. */
    dsm_ctx_t joiner_ctx;
    raid_test_setup_ctx(&joiner_ctx, 3u);
    REQUIRE(raid_init(&joiner_ctx) == DSM_OK);
    CHECK(raid_k_effective(&joiner_ctx) == 2u);
    CHECK(raid_adopt_k(&joiner_ctx, raid_locked_k(&node_ctx)) == DSM_OK);
    CHECK(raid_k_effective(&joiner_ctx) == 3u);
    CHECK(raid_reconfigure(&joiner_ctx) == DSM_OK);
    CHECK(raid_k_effective(&joiner_ctx) == 3u);

    raid_test_teardown_ctx(&joiner_ctx);
    raid_test_teardown_ctx(&node_ctx);
    return 0;
}

static int test_mark_rebuilding_unpopulated_and_dir_done(void)
{
    dsm_ctx_t ctx;
    raid_test_setup_ctx(&ctx, 4u);
    ctx.memb.self_slot = 1u;
    REQUIRE(raid_init(&ctx) == DSM_OK);
    raid_lock_k(&ctx);

    /* Selecciona una pagina cuyo home previo a la baja sea el slot 0. */
    uint32_t k = raid_k_effective(&ctx);
    uint32_t target_page = DSM_PAGE_ID_NONE;
    for (uint32_t p = 0; p < ctx.mem.npages; p++) {
        if (ring_home_of(&ctx, p) == 0u) {
            target_page = p;
            break;
        }
    }
    REQUIRE(target_page != DSM_PAGE_ID_NONE);
    uint32_t target_sid = target_page / k;

    /* La franja aun no fue tocada: las ranuras comienzan en DSM_SLOT_NONE. */
    CHECK(ctx.raid.stripes[target_sid].data_slot[0] == DSM_SLOT_NONE);
    CHECK(ctx.raid.stripes[target_sid].parity_slot == DSM_SLOT_NONE);

    ctx.memb.nodes[0].state = DSM_NODE_DEAD;
    ctx.memb.present[0] &= (uint8_t)~(1u << 0);
    raid_mark_rebuilding(&ctx, 0u);

    CHECK(raid_page_rebuilding(&ctx, target_page) == true);
    CHECK(ctx.raid.stripes[target_sid].state == DSM_STRIPE_REBUILD);

    /* Un DIR_DONE de fallo saca la franja de REBUILD hacia DEGRADED. */
    uint8_t word_raw[DSM_WIRE_WORD_LEN];
    wire_word_t w = { .value = target_sid };
    (void)dsm_pack_word(&w, word_raw);
    dsm_msg_t done_msg;
    memset(&done_msg, 0, sizeof(done_msg));
    done_msg.hdr.type = MSG_DIR_DONE;
    done_msg.hdr.src_slot = ctx.raid.stripes[target_sid].rebuild_wait_slot;
    done_msg.hdr.page_id = target_page;
    done_msg.hdr.status = DSM_ST_BAD_STATE;
    done_msg.hdr.payload_len = DSM_WIRE_WORD_LEN;
    done_msg.payload = word_raw;
    raid_on_dir_done(&ctx, &done_msg);

    CHECK(raid_page_rebuilding(&ctx, target_page) == false);
    CHECK(ctx.raid.stripes[target_sid].state == DSM_STRIPE_DEGRADED);

    /* El cierre global (UINT32_MAX) despeja franjas restantes de ese lider. */
    for (uint32_t sid = 0; sid < ctx.raid.nstripes; sid++) {
        if (ctx.raid.stripes[sid].state == DSM_STRIPE_REBUILD &&
            ctx.raid.stripes[sid].rebuild_wait_slot < MAX_NODES) {
            uint32_t waiter = ctx.raid.stripes[sid].rebuild_wait_slot;
            wire_word_t sw = { .value = UINT32_MAX };
            (void)dsm_pack_word(&sw, word_raw);
            done_msg.hdr.src_slot = waiter;
            done_msg.hdr.page_id = 0u;
            done_msg.hdr.status = DSM_ST_OK;
            raid_on_dir_done(&ctx, &done_msg);
            CHECK(ctx.raid.stripes[sid].state == DSM_STRIPE_ACTIVE);
            break;
        }
    }

    raid_test_teardown_ctx(&ctx);
    return 0;
}

static int test_install_rejects_incremental_delta(void)
{
    dsm_ctx_t ctx;
    raid_test_setup_ctx(&ctx, 4u);
    REQUIRE(raid_init(&ctx) == DSM_OK);
    raid_lock_k(&ctx);

    /* Encuentra una franja cuya paridad recaiga en self_slot. */
    uint32_t k = raid_k_effective(&ctx);
    uint32_t sid = UINT32_MAX;
    stripe_wire_t sw;
    memset(&sw, 0, sizeof(sw));
    for (uint32_t cand = 0; cand < ctx.raid.nstripes; cand++) {
        uint32_t dslot[DSM_RAID_MAX_K];
        for (uint32_t j = 0; j < k; j++) {
            dslot[j] = ring_home_of(&ctx, cand * k + j);
        }
        bool in_data = false;
        for (uint32_t j = 0; j < k; j++) {
            if (dslot[j] == 0u) in_data = true;
        }
        if (!in_data && (cand == 0u || cand >= 4u)) {
            sid = cand;
            sw.stripe_id = cand;
            sw.k = (uint8_t)k;
            sw.parity_slot = 0u;
            for (uint32_t j = 0; j < k; j++) {
                sw.data_page[j] = cand * k + j;
                sw.data_slot[j] = dslot[j];
            }
            break;
        }
    }
    REQUIRE(sid != UINT32_MAX);

    /* Simula la recepcion de STRIPE_PUT dejando la franja en INSTALL v=5. */
    uint8_t put_raw[DSM_STRIPE_WIRE_LEN];
    (void)dsm_pack_stripe(&sw, put_raw);
    dsm_msg_t put_msg;
    memset(&put_msg, 0, sizeof(put_msg));
    put_msg.hdr.type = MSG_STRIPE_PUT;
    put_msg.hdr.src_slot = 1u;
    put_msg.hdr.dst_slot = 0u;
    put_msg.hdr.data_version = 5u;
    put_msg.hdr.payload_len = DSM_STRIPE_WIRE_LEN;
    put_msg.payload = put_raw;
    raid_on_stripe_put(&ctx, &put_msg);

    CHECK(ctx.raid.stripes[sid].state == DSM_STRIPE_INSTALL);
    CHECK(ctx.raid.stripes[sid].version == 5u);
    CHECK(ctx.raid.stripes[sid].parity_frame_valid == 0u);

    uint32_t ps = ctx.raid.page_size;
    uint8_t *inc_buf = malloc(ps);
    uint8_t *full_buf = malloc(ps);
    uint8_t *payload = malloc((size_t)DSM_PARITY_DELTA_HDR_LEN + ps);
    REQUIRE(inc_buf != NULL && full_buf != NULL && payload != NULL);
    memset(inc_buf, 0x3Cu, ps);
    memset(full_buf, 0xA5u, ps);

    parity_delta_wire_t dw = { .stripe_id = sid };
    size_t plen = dsm_pack_parity_delta(&dw, inc_buf, ps, payload);
    dsm_msg_t delta_msg;
    memset(&delta_msg, 0, sizeof(delta_msg));
    delta_msg.hdr.type = MSG_PARITY_DELTA;
    delta_msg.hdr.src_slot = 1u;
    delta_msg.hdr.dst_slot = 0u;
    delta_msg.hdr.data_version = 6u;
    delta_msg.hdr.flags = 0u;
    delta_msg.hdr.payload_len = (uint32_t)plen;
    delta_msg.payload = payload;

    /* Un delta incremental durante INSTALL no debe activar ni alterar la franja. */
    raid_on_parity_delta(&ctx, &delta_msg);
    CHECK(ctx.raid.stripes[sid].state == DSM_STRIPE_INSTALL);
    CHECK(ctx.raid.stripes[sid].version == 5u);
    CHECK(ctx.raid.stripes[sid].parity_frame_valid == 0u);
    CHECK(ctx.raid.parity[sid][0] == 0u);

    /* El marco completo con DSM_FLAG_HAS_DATA si instala y activa la franja. */
    plen = dsm_pack_parity_delta(&dw, full_buf, ps, payload);
    delta_msg.hdr.flags = DSM_FLAG_HAS_DATA;
    delta_msg.hdr.payload_len = (uint32_t)plen;
    raid_on_parity_delta(&ctx, &delta_msg);
    CHECK(ctx.raid.stripes[sid].state == DSM_STRIPE_ACTIVE);
    CHECK(ctx.raid.stripes[sid].version == 6u);
    CHECK(ctx.raid.stripes[sid].parity_frame_valid == 1u);
    CHECK(ctx.raid.parity[sid][0] == 0xA5u);

    free(inc_buf);
    free(full_buf);
    free(payload);
    raid_test_teardown_ctx(&ctx);
    return 0;
}

static int test_rebuild_queue_per_context_isolation(void)
{
    dsm_ctx_t a, b;
    raid_test_setup_ctx(&a, 4u);
    raid_test_setup_ctx(&b, 4u);
    REQUIRE(raid_init(&a) == DSM_OK);
    REQUIRE(raid_init(&b) == DSM_OK);

    a.memb.nodes[3].state = DSM_NODE_DEAD;
    a.memb.present[0] &= (uint8_t)~(1u << 3);
    raid_mark_rebuilding(&a, 3u);
    CHECK(a.raid.rebuild_pending == true);
    CHECK(b.raid.rebuild_pending == false);

    raid_on_node_down(&a, 3u);
    raid_shutdown(&b);
    CHECK(a.raid.stripes != NULL);

    raid_shutdown(&a);
    ring_free(&a.ring);
    net_destroy(&a);
    membership_destroy(&a);
    ring_free(&b.ring);
    net_destroy(&b);
    membership_destroy(&b);
    return 0;
}

static int test_write_failure_preserves_version(void)
{
    dsm_ctx_t ctx;
    raid_test_setup_ctx(&ctx, 4u);
    REQUIRE(raid_init(&ctx) == DSM_OK);
    raid_lock_k(&ctx);

    uint32_t k = raid_k_effective(&ctx);
    uint32_t page = 0u;
    uint32_t sid = page / k;
    uint8_t old_buf[4096];
    uint8_t new_buf[4096];
    memset(old_buf, 0x00u, sizeof(old_buf));
    memset(new_buf, 0x77u, sizeof(new_buf));

    /* Sin conexion de red hacia el custodio, el fallo no debe adelantar version. */
    int rc = raid_on_write(&ctx, page, old_buf, new_buf);
    CHECK(rc != DSM_OK);
    CHECK(ctx.raid.stripes[sid].version == 0u);

    raid_test_teardown_ctx(&ctx);
    return 0;
}

static int test_suspect_preserves_parity_slot(void)
{
    dsm_ctx_t ctx;
    raid_test_setup_ctx(&ctx, 4u);
    REQUIRE(raid_init(&ctx) == DSM_OK);
    raid_lock_k(&ctx);

    uint32_t k = raid_k_effective(&ctx);
    uint32_t sid = UINT32_MAX;
    uint32_t ps = ctx.raid.page_size;
    uint8_t *delta = calloc(1, ps);
    uint8_t *payload = malloc((size_t)DSM_PARITY_DELTA_HDR_LEN + ps);
    REQUIRE(delta != NULL && payload != NULL);

    /* Elige una franja donde el custodio inicial de paridad sea el slot 0. */
    for (uint32_t cand = 0; cand < ctx.raid.nstripes; cand++) {
        bool in_data = false;
        for (uint32_t j = 0; j < k; j++) {
            if (ring_home_of(&ctx, cand * k + j) == 0u) in_data = true;
        }
        if (!in_data && (cand == 0u || cand >= 4u)) {
            sid = cand;
            break;
        }
    }
    REQUIRE(sid != UINT32_MAX);

    parity_delta_wire_t dw = { .stripe_id = sid };
    size_t plen = dsm_pack_parity_delta(&dw, delta, ps, payload);
    dsm_msg_t msg;
    memset(&msg, 0, sizeof(msg));
    msg.hdr.type = MSG_PARITY_DELTA;
    msg.hdr.src_slot = 1u;
    msg.hdr.dst_slot = 0u;
    msg.hdr.data_version = 1u;
    msg.hdr.payload_len = (uint32_t)plen;
    msg.payload = payload;

    raid_on_parity_delta(&ctx, &msg);
    CHECK(ctx.raid.stripes[sid].parity_slot == 0u);
    CHECK(ctx.raid.stripes[sid].version == 1u);

    /* Aunque el slot 0 pase a SUSPECT, mantiene su rol de custodio de paridad. */
    ctx.memb.nodes[0].state = DSM_NODE_SUSPECT;
    msg.hdr.data_version = 2u;
    raid_on_parity_delta(&ctx, &msg);
    CHECK(ctx.raid.stripes[sid].parity_slot == 0u);
    CHECK(ctx.raid.stripes[sid].version == 2u);

    free(delta);
    free(payload);
    raid_test_teardown_ctx(&ctx);
    return 0;
}

int main(void)
{
    printf("=== Test Suite: RAID rebuild ===\n");

    RUN_TEST(test_rebuild_dato_con_paridad);
    RUN_TEST(test_rebuild_solo_dato_superviviente);
    RUN_TEST(test_rebuild_paridad_con_datos);
    RUN_TEST(test_rebuild_pagina_multibyte);
    RUN_TEST(test_adopt_locked_k);
    RUN_TEST(test_mark_rebuilding_unpopulated_and_dir_done);
    RUN_TEST(test_install_rejects_incremental_delta);
    RUN_TEST(test_rebuild_queue_per_context_isolation);
    RUN_TEST(test_write_failure_preserves_version);
    RUN_TEST(test_suspect_preserves_parity_slot);

    printf("%d pruebas ejecutadas, %d fallos\n", g_tests, g_fails);
    return g_fails ? 1 : 0;
}
