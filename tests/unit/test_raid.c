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
    ctx->cfg.redundancy = true;
    ctx->mem.page_size = ctx->cfg.page_size;
    ctx->mem.view_size = ctx->cfg.view_size;
    ctx->mem.npages = 64u;
    pthread_rwlock_init(&ctx->memb.rw, NULL);
    for (uint32_t s = 0; s < alive_nodes; s++) {
        ctx->memb.present[s / 8u] |= (uint8_t)(1u << (s % 8u));
        ctx->memb.nodes[s].slot = s;
        ctx->memb.nodes[s].state = DSM_NODE_ALIVE;
        ctx->memb.nodes[s].mem_pages = 1024u;
        ctx->memb.nodes[s].is_client = 0u;
    }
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

    raid_shutdown(&joiner_ctx);
    pthread_rwlock_destroy(&joiner_ctx.memb.rw);
    raid_shutdown(&node_ctx);
    pthread_rwlock_destroy(&node_ctx.memb.rw);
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

    printf("%d pruebas ejecutadas, %d fallos\n", g_tests, g_fails);
    return g_fails ? 1 : 0;
}
