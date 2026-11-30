/**
 * @file config.c
 * @brief Carga, valida y presenta la configuración local del nodo DSM.
 *
 * También calcula el hash canónico de los parámetros que deben coincidir
 * entre miembros; las opciones locales de cada proceso quedan fuera de él.
 */
#include "config.h"
#include "wire.h"
#include "log.h"
#include <stdio.h>
#include <stdarg.h>
#include <stdlib.h>
#include <string.h>
#include <ctype.h>
#include <unistd.h>
#include <errno.h>
#include <sys/stat.h>
#include <arpa/inet.h>

/* Recorta espacios en blanco al inicio y al final de una cadena en sitio */
static char *trim_whitespace(char *str)
{
    while (isspace((unsigned char)*str)) str++;
    if (*str == 0) return str;

    char *end = str + strlen(str) - 1;
    while (end > str && isspace((unsigned char)*end)) end--;
    end[1] = '\0';
    return str;
}

/* Parsea un entero de 64 bits verificando formato estricto y rango.
 * Rechaza signo negativo (strtoull lo aceptaria y desbordaria silenciosamente),
 * cadenas vacias y cualquier caracter de cola que no sea espacio. */
static int parse_u64(const char *val_str, uint64_t *out)
{
    if (!val_str || *val_str == '\0' || *val_str == '-') {
        return -1;
    }
    char *endptr = NULL;
    errno = 0;
    /* Base 0: admite hexadecimal (0x) y octal implícito (0), igual que la
     * documentación del archivo de configuración. */
    unsigned long long v = strtoull(val_str, &endptr, 0);
    if (errno != 0 || endptr == val_str) {
        return -1;
    }
    while (*endptr) {
        if (!isspace((unsigned char)*endptr)) return -1;
        endptr++;
    }
    *out = (uint64_t)v;
    return 0;
}

/* Parsea un entero de 32 bits */
static int parse_u32(const char *val_str, uint32_t *out)
{
    uint64_t v = 0;
    if (parse_u64(val_str, &v) != 0 || v > UINT32_MAX) {
        return -1;
    }
    *out = (uint32_t)v;
    return 0;
}

/* Parsea un entero de 16 bits */
static int parse_u16(const char *val_str, uint16_t *out)
{
    uint64_t v = 0;
    if (parse_u64(val_str, &v) != 0 || v > UINT16_MAX) {
        return -1;
    }
    *out = (uint16_t)v;
    return 0;
}

/* Parsea flotante con hasta 3 decimales significativos y lo convierte a
 * milesimas enteras. Se hace analisis lexico (no strtod) para que la
 * conversion sea exacta y determinista: "1.25" -> 1250, "1.2" -> 1200,
 * "1" -> 1000. Se rechazan exponentes, signos, valores < 1.0 y cualquier
 * digito distinto de cero mas alla del tercer decimal. */
static int parse_slack_permille(const char *s, uint32_t *out)
{
    if (!s || *s == '\0' || *s == '-' || *s == '+') {
        return -1;
    }

    const char *p = s;
    uint64_t whole = 0;
    int whole_digits = 0;

    while (isdigit((unsigned char)*p)) {
        if (whole > 4000000000ULL) return -1;   /* desbordamiento temprano */
        whole = whole * 10u + (uint64_t)(*p - '0');
        whole_digits++;
        p++;
    }
    if (whole_digits == 0) {
        return -1;
    }

    uint32_t frac = 0;
    int frac_digits = 0;

    if (*p == '.') {
        p++;
        if (!isdigit((unsigned char)*p)) {
            return -1;                          /* "1." no es valido */
        }
        while (isdigit((unsigned char)*p)) {
            if (frac_digits < 3) {
                frac = frac * 10u + (uint32_t)(*p - '0');
            } else if (*p != '0') {
                return -1;                      /* mas de 3 decimales reales */
            }
            frac_digits++;
            p++;
        }
    }

    while (*p) {
        if (!isspace((unsigned char)*p)) return -1;
        p++;
    }

    while (frac_digits < 3) {
        frac *= 10u;
        frac_digits++;
    }

    uint64_t total = whole * 1000ULL + (uint64_t)frac;
    if (total > UINT32_MAX) {
        return -1;
    }
    if (total < 1000ULL) {
        return -1;                              /* HOME_SLACK >= 1.0 */
    }

    *out = (uint32_t)total;
    return 0;
}

/* Parsea un booleano en las formas true/false y 1/0. */
static int parse_bool(const char *val_str, bool *out)
{
    if (!val_str) return -1;
    if (strcasecmp(val_str, "true") == 0 || strcmp(val_str, "1") == 0) {
        *out = true;
        return 0;
    }
    if (strcasecmp(val_str, "false") == 0 || strcmp(val_str, "0") == 0) {
        *out = false;
        return 0;
    }
    return -1;
}

/* Niveles admitidos por src/log.c. Un valor desconocido no debe aceptarse en
 * silencio: el nodo arrancaría con INFO aunque el archivo pida otra cosa. */
static bool log_level_valid(const char *val_str)
{
    if (!val_str) return false;
    return strcasecmp(val_str, "ERROR") == 0 ||
           strcasecmp(val_str, "WARN")  == 0 ||
           strcasecmp(val_str, "INFO")  == 0 ||
           strcasecmp(val_str, "DEBUG") == 0 ||
           strcasecmp(val_str, "TRACE") == 0;
}

/* Parsea una dirección IPv4 y la devuelve en orden de host. */
static int parse_ipv4(const char *val_str, uint32_t *out)
{
    if (!val_str || *val_str == '\0') return -1;
    struct in_addr addr;
    if (inet_pton(AF_INET, val_str, &addr) != 1) return -1;
    *out = ntohl(addr.s_addr);
    return 0;
}

/* Máscara de bits para detectar claves duplicadas. Los bits son consecutivos:
 * la mascara cabe en uint64_t y no deja huecos, de modo que su ancho es el
 * numero de claves reconocidas por el parser. */
#define KEY_CLUSTER_ID          (1ULL << 0)
#define KEY_PAGE_SIZE           (1ULL << 1)
#define KEY_BASE_ADDR           (1ULL << 2)
#define KEY_BASE_ADDR_TSAN      (1ULL << 3)
#define KEY_VIEW_SIZE           (1ULL << 4)
#define KEY_NODE_MEM            (1ULL << 5)
#define KEY_MAX_RUNTIME_NODES   (1ULL << 6)
#define KEY_VNODES_PER_MB       (1ULL << 7)
#define KEY_REDUNDANCY          (1ULL << 8)
#define KEY_PORT_MIN            (1ULL << 9)
#define KEY_PORT_MAX            (1ULL << 10)
#define KEY_CONNECT_TIMEOUT_MS  (1ULL << 11)
#define KEY_DISCOVERY_TIMEOUT_MS (1ULL << 12)
#define KEY_SEND_TIMEOUT_MS     (1ULL << 13)
#define KEY_REQUEST_TIMEOUT_MS  (1ULL << 14)
#define KEY_REQUEST_RETRIES     (1ULL << 15)
#define KEY_RECONNECT_MIN_MS    (1ULL << 16)
#define KEY_RECONNECT_MAX_MS    (1ULL << 17)
#define KEY_HB_INTERVAL_MS      (1ULL << 18)
#define KEY_HB_SUSPECT          (1ULL << 19)
#define KEY_HB_DEAD             (1ULL << 20)
#define KEY_WORKER_THREADS      (1ULL << 21)
#define KEY_DISPATCHER_THREADS  (1ULL << 22)
#define KEY_PAGE_LOCK_STRIPES   (1ULL << 23)
#define KEY_HOME_SLACK          (1ULL << 24)
#define KEY_LOCK_TIMEOUT_MS     (1ULL << 25)
#define KEY_WORKER_QUEUE_CAP    (1ULL << 26)
#define KEY_LOG_LEVEL           (1ULL << 27)
#define KEY_CHUNK_PAGES         (1ULL << 28)
#define KEY_WAIT_POOL_ENTRIES   (1ULL << 29)
#define KEY_OUTPUT_DIR          (1ULL << 30)
#define KEY_DIST_TIMEOUT_MS     (1ULL << 31)
#define KEY_DISCOVERY_GROUP     (1ULL << 32)
#define KEY_DISCOVERY_PORT      (1ULL << 33)

/* Rol del proceso segun DSM_MODE; se aplica despues de leer el archivo. */
static int config_load_mode(dsm_config_t *cfg);

/* Serializa solo las claves que deben coincidir en todos los nodos. El orden
 * es fijo y cada valor ocupa un ancho constante, de modo que dos archivos con
 * los mismos valores compartidos producen el mismo CRC32 aunque difieran en
 * NODE_MEM, rutas, hilos o temporizaciones locales. */
static uint32_t config_shared_hash(const dsm_config_t *cfg)
{
    char canon[512];
    int n = snprintf(canon, sizeof(canon),
                     "CLUSTER_ID=%08X;"
                     "PAGE_SIZE=%u;"
                     "BASE_ADDR=%016llX;"
                     "VIEW_SIZE=%016llX;"
                     "PORT_MIN=%u;"
                     "PORT_MAX=%u;"
                     "DISCOVERY_GROUP=%08X;"
                     "DISCOVERY_PORT=%u;"
                     "VNODES_PER_MB=%u;"
                     "HOME_SLACK=%u;"
                     "REDUNDANCY=%u;",
                     cfg->cluster_id,
                     cfg->page_size,
                     (unsigned long long)cfg->base_addr,
                     (unsigned long long)cfg->view_size,
                     cfg->port_min,
                     cfg->port_max,
                     cfg->discovery_group,
                     cfg->discovery_port,
                     cfg->vnodes_per_mb,
                     cfg->home_slack_permille,
                     cfg->redundancy ? 1u : 0u);
    if (n <= 0 || (size_t)n >= sizeof(canon)) return 0;
    return dsm_crc32(0, (const uint8_t *)canon, (size_t)n);
}

int config_load(dsm_config_t *cfg, const char *path)
{
    if (!cfg) return DSM_ERR_INVALID;
    if (!path) path = "dsm.conf";

    memset(cfg, 0, sizeof(*cfg));

    /* Valores predeterminados recomendados */
    cfg->cluster_id           = 0x534F3031;
    cfg->page_size            = 4096;
    cfg->base_addr            = 0x200000000000ULL;
    cfg->base_addr_tsan       = 0x4000000000ULL;
    cfg->view_size            = 4294967296ULL;
    cfg->node_mem             = 268435456ULL;
    cfg->max_runtime_nodes    = 256;
    cfg->vnodes_per_mb        = 16;
    cfg->redundancy           = false;
    cfg->chunk_pages          = 1;
    cfg->port_min             = 27600;
    cfg->port_max             = 27699;
    cfg->discovery_group      = 0xEFFF2A63u;   /* 239.255.42.99 */
    cfg->discovery_port       = 27699;
    cfg->connect_timeout_ms   = 200;
    cfg->discovery_timeout_ms = 300;
    cfg->send_timeout_ms      = 2000;
    cfg->request_timeout_ms   = 3000;
    cfg->request_retries      = 3;
    cfg->reconnect_min_ms     = 100;
    cfg->reconnect_max_ms     = 2000;
    cfg->hb_interval_ms       = 500;
    cfg->hb_suspect           = 3;
    cfg->hb_dead              = 6;
    cfg->worker_threads       = 4;
    cfg->dispatcher_threads   = 2;
    cfg->page_lock_stripes    = 256;
    cfg->home_slack_permille   = 1250;
    cfg->lock_timeout_ms      = 10000;
    cfg->worker_queue_cap     = 4096;
    /* Capacidad de particiones de un trabajo distribuido, no conjunto de espera. */
    cfg->wait_pool_entries    = 64;
    cfg->dist_timeout_ms      = 5000;
    strncpy(cfg->log_level, "INFO", sizeof(cfg->log_level) - 1);
    snprintf(cfg->output_dir, sizeof(cfg->output_dir), "%s", "reports");

    FILE *f = fopen(path, "rb");
    if (!f) {
        DSM_LOG_ERR("No se pudo abrir el archivo de configuración '%s': %s", path, strerror(errno));
        return DSM_ERR_CONFIG;
    }

    /* stat en lugar de fseek/ftell: una ruta que apunta a un directorio o a un
     * dispositivo no es un archivo de configuracion valido y ftell no la
     * distingue de un archivo vacio. */
    struct stat st;
    if (fstat(fileno(f), &st) != 0 || !S_ISREG(st.st_mode)) {
        fclose(f);
        DSM_LOG_ERR("La ruta de configuración '%s' no es un archivo regular", path);
        return DSM_ERR_CONFIG;
    }

    if (st.st_size < 0 || (uint64_t)st.st_size > 1024ULL * 1024ULL) {
        fclose(f);
        DSM_LOG_ERR("Archivo de configuración inválido o demasiado grande");
        return DSM_ERR_CONFIG;
    }

    size_t fsize = (size_t)st.st_size;
    uint8_t *raw_buf = malloc(fsize + 1);
    if (!raw_buf) {
        fclose(f);
        return DSM_ERR_MEM;
    }

    if (fread(raw_buf, 1, fsize, f) != fsize) {
        free(raw_buf);
        fclose(f);
        return DSM_ERR_CONFIG;
    }
    fclose(f);

    /* Un NUL dentro del archivo truncaria el cursor sin avisar: el nodo
     * arrancaria con los valores anteriores al byte y un hash distinto al que
     * el archivo parece declarar. Un archivo de texto no tiene NUL. */
    if (fsize > 0 && memchr(raw_buf, '\0', fsize) != NULL) {
        DSM_LOG_ERR("El archivo de configuración '%s' contiene un byte NUL", path);
        free(raw_buf);
        return DSM_ERR_CONFIG;
    }
    raw_buf[fsize] = '\0';

    /* Procesar linea por linea */
    uint64_t seen_keys = 0;
    char *cursor = (char *)raw_buf;
    int line_num = 0;

    while (cursor && *cursor) {
        line_num++;
        char *line_end = strchr(cursor, '\n');
        if (line_end) {
            *line_end = '\0';
        }

        /* Descartar comentarios en la linea (#). Un '#' dentro de un valor
         * (por ejemplo una ruta /tmp/a#b) no abre comentario: solo lo hace al
         * inicio de la linea o tras un espacio. */
        for (char *p = cursor; *p; p++) {
            if (*p != '#') continue;
            if (p == cursor || isspace((unsigned char)p[-1])) {
                *p = '\0';
                break;
            }
        }

        char *trimmed = trim_whitespace(cursor);
        if (*trimmed == '\0') {
            cursor = line_end ? line_end + 1 : NULL;
            continue;
        }

        char *eq = strchr(trimmed, '=');
        if (!eq) {
            DSM_LOG_ERR("Error en %s:%d: línea sin separador '=': '%s'", path, line_num, trimmed);
            free(raw_buf);
            return DSM_ERR_CONFIG;
        }

        *eq = '\0';
        char *key = trim_whitespace(trimmed);
        char *val = trim_whitespace(eq + 1);

        uint64_t mask = 0;
        int parse_err = 0;

        if (strcasecmp(key, "CLUSTER_ID") == 0) {
            mask = KEY_CLUSTER_ID;
            parse_err = parse_u32(val, &cfg->cluster_id);
        } else if (strcasecmp(key, "PAGE_SIZE") == 0) {
            mask = KEY_PAGE_SIZE;
            parse_err = parse_u32(val, &cfg->page_size);
        } else if (strcasecmp(key, "BASE_ADDR") == 0) {
            mask = KEY_BASE_ADDR;
            parse_err = parse_u64(val, &cfg->base_addr);
        } else if (strcasecmp(key, "BASE_ADDR_TSAN") == 0) {
            mask = KEY_BASE_ADDR_TSAN;
            parse_err = parse_u64(val, &cfg->base_addr_tsan);
        } else if (strcasecmp(key, "VIEW_SIZE") == 0) {
            mask = KEY_VIEW_SIZE;
            parse_err = parse_u64(val, &cfg->view_size);
        } else if (strcasecmp(key, "NODE_MEM") == 0) {
            mask = KEY_NODE_MEM;
            parse_err = parse_u64(val, &cfg->node_mem);
        } else if (strcasecmp(key, "MAX_RUNTIME_NODES") == 0) {
            mask = KEY_MAX_RUNTIME_NODES;
            parse_err = parse_u32(val, &cfg->max_runtime_nodes);
        } else if (strcasecmp(key, "VNODES_PER_MB") == 0) {
            mask = KEY_VNODES_PER_MB;
            parse_err = parse_u32(val, &cfg->vnodes_per_mb);
        } else if (strcasecmp(key, "REDUNDANCY") == 0) {
            mask = KEY_REDUNDANCY;
            parse_err = parse_bool(val, &cfg->redundancy);
        } else if (strcasecmp(key, "CHUNK_PAGES") == 0) {
            mask = KEY_CHUNK_PAGES;
            parse_err = parse_u32(val, &cfg->chunk_pages);
        } else if (strcasecmp(key, "PORT_MIN") == 0) {
            mask = KEY_PORT_MIN;
            parse_err = parse_u16(val, &cfg->port_min);
        } else if (strcasecmp(key, "PORT_MAX") == 0) {
            mask = KEY_PORT_MAX;
            parse_err = parse_u16(val, &cfg->port_max);
        } else if (strcasecmp(key, "DISCOVERY_GROUP") == 0) {
            mask = KEY_DISCOVERY_GROUP;
            parse_err = parse_ipv4(val, &cfg->discovery_group);
        } else if (strcasecmp(key, "DISCOVERY_PORT") == 0) {
            mask = KEY_DISCOVERY_PORT;
            parse_err = parse_u16(val, &cfg->discovery_port);
        } else if (strcasecmp(key, "CONNECT_TIMEOUT_MS") == 0) {
            mask = KEY_CONNECT_TIMEOUT_MS;
            parse_err = parse_u32(val, &cfg->connect_timeout_ms);
        } else if (strcasecmp(key, "DISCOVERY_TIMEOUT_MS") == 0) {
            mask = KEY_DISCOVERY_TIMEOUT_MS;
            parse_err = parse_u32(val, &cfg->discovery_timeout_ms);
        } else if (strcasecmp(key, "SEND_TIMEOUT_MS") == 0) {
            mask = KEY_SEND_TIMEOUT_MS;
            parse_err = parse_u32(val, &cfg->send_timeout_ms);
        } else if (strcasecmp(key, "REQUEST_TIMEOUT_MS") == 0) {
            mask = KEY_REQUEST_TIMEOUT_MS;
            parse_err = parse_u32(val, &cfg->request_timeout_ms);
        } else if (strcasecmp(key, "REQUEST_RETRIES") == 0) {
            mask = KEY_REQUEST_RETRIES;
            parse_err = parse_u32(val, &cfg->request_retries);
        } else if (strcasecmp(key, "RECONNECT_MIN_MS") == 0) {
            mask = KEY_RECONNECT_MIN_MS;
            parse_err = parse_u32(val, &cfg->reconnect_min_ms);
        } else if (strcasecmp(key, "RECONNECT_MAX_MS") == 0) {
            mask = KEY_RECONNECT_MAX_MS;
            parse_err = parse_u32(val, &cfg->reconnect_max_ms);
        } else if (strcasecmp(key, "HB_INTERVAL_MS") == 0) {
            mask = KEY_HB_INTERVAL_MS;
            parse_err = parse_u32(val, &cfg->hb_interval_ms);
        } else if (strcasecmp(key, "HB_SUSPECT") == 0) {
            mask = KEY_HB_SUSPECT;
            parse_err = parse_u32(val, &cfg->hb_suspect);
        } else if (strcasecmp(key, "HB_DEAD") == 0) {
            mask = KEY_HB_DEAD;
            parse_err = parse_u32(val, &cfg->hb_dead);
        } else if (strcasecmp(key, "WORKER_THREADS") == 0) {
            mask = KEY_WORKER_THREADS;
            parse_err = parse_u32(val, &cfg->worker_threads);
        } else if (strcasecmp(key, "DISPATCHER_THREADS") == 0) {
            mask = KEY_DISPATCHER_THREADS;
            parse_err = parse_u32(val, &cfg->dispatcher_threads);
        } else if (strcasecmp(key, "PAGE_LOCK_STRIPES") == 0) {
            mask = KEY_PAGE_LOCK_STRIPES;
            parse_err = parse_u32(val, &cfg->page_lock_stripes);
        } else if (strcasecmp(key, "HOME_SLACK") == 0) {
            mask = KEY_HOME_SLACK;
            parse_err = parse_slack_permille(val, &cfg->home_slack_permille);
        } else if (strcasecmp(key, "LOCK_TIMEOUT_MS") == 0) {
            mask = KEY_LOCK_TIMEOUT_MS;
            parse_err = parse_u32(val, &cfg->lock_timeout_ms);
        } else if (strcasecmp(key, "WORKER_QUEUE_CAP") == 0) {
            mask = KEY_WORKER_QUEUE_CAP;
            parse_err = parse_u32(val, &cfg->worker_queue_cap);
        } else if (strcasecmp(key, "WAIT_POOL_ENTRIES") == 0) {
            mask = KEY_WAIT_POOL_ENTRIES;
            parse_err = parse_u32(val, &cfg->wait_pool_entries);
        } else if (strcasecmp(key, "DIST_TIMEOUT_MS") == 0) {
            mask = KEY_DIST_TIMEOUT_MS;
            parse_err = parse_u32(val, &cfg->dist_timeout_ms);
        } else if (strcasecmp(key, "OUTPUT_DIR") == 0) {
            mask = KEY_OUTPUT_DIR;
            if (strlen(val) < sizeof(cfg->output_dir)) {
                snprintf(cfg->output_dir, sizeof(cfg->output_dir), "%s", val);
            } else {
                parse_err = -1;
            }
        } else if (strcasecmp(key, "DSM_LOG_LEVEL") == 0 || strcasecmp(key, "LOG_LEVEL") == 0) {
            mask = KEY_LOG_LEVEL;
            if (strlen(val) >= sizeof(cfg->log_level) ||
                !log_level_valid(val)) {
                parse_err = -1;
            }
            if (parse_err == 0) {
                snprintf(cfg->log_level, sizeof(cfg->log_level), "%s", val);
                dsm_log_set_level(dsm_log_level_from_str(val));
            }
        } else {
            DSM_LOG_ERR("Clave de configuración desconocida en %s:%d: '%s'", path, line_num, key);
            free(raw_buf);
            return DSM_ERR_CONFIG;
        }

        if (parse_err != 0) {
            DSM_LOG_ERR("Valor inválido para clave '%s' en %s:%d: '%s'", key, path, line_num, val);
            free(raw_buf);
            return DSM_ERR_CONFIG;
        }

        if (mask != 0) {
            if (seen_keys & mask) {
                DSM_LOG_ERR("Clave duplicada '%s' en %s:%d", key, path, line_num);
                free(raw_buf);
                return DSM_ERR_CONFIG;
            }
            seen_keys |= mask;
        }

        cursor = line_end ? line_end + 1 : NULL;
    }

    free(raw_buf);
    cfg->shared_hash = config_shared_hash(cfg);

    /* Primero se valida el archivo y despues se resuelve el rol: un archivo
     * invalido falla igual en los dos modos. */
    int rc = config_validate(cfg);
    if (rc != DSM_OK) {
        return rc;
    }
    return config_load_mode(cfg);
}

/*
 * El rol del proceso (nodo completo o cliente) no vive en dsm.conf: el archivo
 * describe el cluster y lo comparten todos sus miembros, mientras que el rol es
 * una propiedad de cada proceso. Se toma de DSM_MODE para que dos procesos
 * con el mismo archivo difieran solo en lo que aportan. Un valor desconocido es
 * un error de configuración y no un modo por defecto silencioso.
 */
static int config_load_mode(dsm_config_t *cfg)
{
    const char *mode = getenv("DSM_MODE");
    if (!mode || *mode == '\0') {
        cfg->client_mode = false;
        return DSM_OK;
    }
    if (strcasecmp(mode, "node") == 0) {
        cfg->client_mode = false;
        return DSM_OK;
    }
    if (strcasecmp(mode, "client") == 0) {
        cfg->client_mode = true;
        return DSM_OK;
    }

    DSM_LOG_ERR("DSM_MODE inválido: '%s'; valores admitidos: node, client", mode);
    return DSM_ERR_CONFIG;
}

int config_validate(dsm_config_t *cfg)
{
    if (!cfg) return DSM_ERR_INVALID;

    if (cfg->max_runtime_nodes > MAX_NODES) {
        DSM_LOG_ERR("MAX_RUNTIME_NODES no puede superar %d; recompile con -DMAX_NODES", MAX_NODES);
        return DSM_ERR_CONFIG;
    }

    /* Cero nodos en runtime deja membership_next_free_slot() sin ningun slot
     * posible: el nodo no puede unirse ni solo. */
    if (cfg->max_runtime_nodes == 0) {
        DSM_LOG_ERR("MAX_RUNTIME_NODES debe ser al menos 1");
        return DSM_ERR_CONFIG;
    }

    /* PAGE_SIZE = 0 pasaria los chequeos de modulo y potencia de dos y luego
     * provocaria una division por cero al validar VIEW_SIZE. */
    if (cfg->page_size == 0) {
        DSM_LOG_ERR("PAGE_SIZE debe ser mayor que cero");
        return DSM_ERR_CONFIG;
    }

    long sc_page = sysconf(_SC_PAGESIZE);
    if (sc_page <= 0) sc_page = 4096;
    if (cfg->page_size % (uint32_t)sc_page != 0 || (cfg->page_size & (cfg->page_size - 1)) != 0) {
        DSM_LOG_ERR("PAGE_SIZE debe ser múltiplo de %ld y potencia de dos", sc_page);
        return DSM_ERR_CONFIG;
    }

    /* VIEW_SIZE = 0 es multiplo de cualquier PAGE_SIZE, pero no describe
     * ninguna vista mapeable. */
    if (cfg->view_size == 0) {
        DSM_LOG_ERR("VIEW_SIZE debe ser mayor que cero");
        return DSM_ERR_CONFIG;
    }

    if (cfg->view_size % cfg->page_size != 0) {
        DSM_LOG_ERR("VIEW_SIZE debe ser múltiplo de PAGE_SIZE");
        return DSM_ERR_CONFIG;
    }

    if (cfg->view_size > (64ULL << 30)) {
        DSM_LOG_ERR("VIEW_SIZE no puede exceder 64 GiB");
        return DSM_ERR_CONFIG;
    }

    if (cfg->base_addr % (2 * 1024 * 1024) != 0) {
        DSM_LOG_ERR("BASE_ADDR debe estar alineado a 2 MiB");
        return DSM_ERR_CONFIG;
    }

    /* La vista se mapea en [BASE_ADDR, BASE_ADDR + VIEW_SIZE). Si esa suma
     * desborda uint64, el mmap recibe un rango que cruza el final del espacio
     * de direcciones y falla con EINVAL/ENOMEM ya con hilos creados. */
    if (cfg->base_addr > UINT64_MAX - cfg->view_size) {
        DSM_LOG_ERR("BASE_ADDR + VIEW_SIZE desborda el espacio de direcciones");
        return DSM_ERR_CONFIG;
    }

    /* BASE_ADDR_TSAN se usa como direccion de mmap bajo -DDSM_TSAN. Dejarlo
     * desalineado convierte un error de configuracion en un EINVAL opaco
     * dentro de dsm_mem_init, despues de haber arrancado hilos. */
    if (cfg->base_addr_tsan != 0 &&
        cfg->base_addr_tsan % (2 * 1024 * 1024) != 0) {
        DSM_LOG_ERR("BASE_ADDR_TSAN debe estar alineado a 2 MiB");
        return DSM_ERR_CONFIG;
    }

    if (cfg->port_min > cfg->port_max || (cfg->port_max - cfg->port_min + 1) < 1) {
        DSM_LOG_ERR("Rango de puertos inválido: %u - %u", cfg->port_min, cfg->port_max);
        return DSM_ERR_CONFIG;
    }

    /* El rango debe quedar contenido en el bloque asignado al grupo. Un
     * PORT_MIN/PORT_MAX fuera de [DSM_PORT_BLOCK_MIN, DSM_PORT_BLOCK_MAX]
     * chocaria con los puertos de otro equipo en las mismas maquinas. */
    if (cfg->port_min < DSM_PORT_BLOCK_MIN || cfg->port_max > DSM_PORT_BLOCK_MAX) {
        DSM_LOG_ERR("Rango de puertos [%u, %u] fuera del bloque asignado [%u, %u]",
                    cfg->port_min, cfg->port_max,
                    DSM_PORT_BLOCK_MIN, DSM_PORT_BLOCK_MAX);
        return DSM_ERR_CONFIG;
    }

    if (cfg->hb_suspect >= cfg->hb_dead) {
        DSM_LOG_ERR("HB_SUSPECT debe ser menor que HB_DEAD");
        return DSM_ERR_CONFIG;
    }

    /* membership_evaluate() calcula 'elapsed / hb_interval_ms': un intervalo
     * de cero no es una configuracion lenta, es una division por cero en el
     * hilo de latidos. */
    if (cfg->hb_interval_ms == 0) {
        DSM_LOG_ERR("HB_INTERVAL_MS debe ser mayor que cero");
        return DSM_ERR_CONFIG;
    }

    if (cfg->worker_threads < 1 || cfg->worker_threads > 64 ||
        cfg->dispatcher_threads < 1 || cfg->dispatcher_threads > 64) {
        DSM_LOG_ERR("Número de trabajadores y despachadores fuera de rango [1, 64]");
        return DSM_ERR_CONFIG;
    }

    if ((cfg->page_lock_stripes & (cfg->page_lock_stripes - 1)) != 0 || cfg->page_lock_stripes < 1) {
        DSM_LOG_ERR("PAGE_LOCK_STRIPES debe ser potencia de dos");
        return DSM_ERR_CONFIG;
    }

    if (cfg->node_mem % cfg->page_size != 0 || cfg->node_mem < cfg->page_size) {
        DSM_LOG_ERR("NODE_MEM debe ser múltiplo de PAGE_SIZE y >= PAGE_SIZE");
        return DSM_ERR_CONFIG;
    }

    /* mem_init deriva del presupuesto los marcos de respaldo con
     * NODE_MEM * HOME_SLACK / 1000 / PAGE_SIZE. Un valor enorme desborda la
     * multiplicacion o trunca el cociente a cero, con lo que el nodo anuncia
     * memoria que luego no puede respaldar. */
    if (cfg->home_slack_permille != 0 &&
        cfg->node_mem > UINT64_MAX / cfg->home_slack_permille) {
        DSM_LOG_ERR("NODE_MEM * HOME_SLACK desborda el cálculo de marcos");
        return DSM_ERR_CONFIG;
    }
    uint64_t backing_budget =
        cfg->node_mem * (uint64_t)cfg->home_slack_permille / 1000u;
    uint64_t backing_pages = backing_budget / cfg->page_size;
    if (backing_pages == 0 || backing_pages > UINT32_MAX) {
        DSM_LOG_ERR("NODE_MEM produce %llu marcos de respaldo; el rango válido "
                    "es 1 a %u",
                    (unsigned long long)backing_pages, UINT32_MAX);
        return DSM_ERR_CONFIG;
    }

    /* El grupo de descubrimiento debe ser una dirección multicast IPv4 y el
     * puerto un destino válido. */
    if ((cfg->discovery_group & 0xF0000000u) != 0xE0000000u) {
        DSM_LOG_ERR("DISCOVERY_GROUP debe ser una dirección multicast IPv4");
        return DSM_ERR_CONFIG;
    }

    if (cfg->discovery_port == 0) {
        DSM_LOG_ERR("DISCOVERY_PORT debe ser mayor que cero");
        return DSM_ERR_CONFIG;
    }

    if (cfg->chunk_pages < 1) {
        DSM_LOG_ERR("CHUNK_PAGES debe ser al menos 1");
        return DSM_ERR_CONFIG;
    }

    if (cfg->wait_pool_entries < 1) {
        DSM_LOG_ERR("WAIT_POOL_ENTRIES debe ser al menos 1");
        return DSM_ERR_CONFIG;
    }

    if (cfg->dist_timeout_ms == 0) {
        DSM_LOG_ERR("DIST_TIMEOUT_MS debe ser mayor que cero");
        return DSM_ERR_CONFIG;
    }

    /* Los plazos de red y descubrimiento alimentan poll/deadlines directamente;
     * un valor de cero vence de inmediato antes de completar el intercambio. */
    if (cfg->connect_timeout_ms == 0) {
        DSM_LOG_ERR("CONNECT_TIMEOUT_MS debe ser mayor que cero");
        return DSM_ERR_CONFIG;
    }

    if (cfg->discovery_timeout_ms == 0) {
        DSM_LOG_ERR("DISCOVERY_TIMEOUT_MS debe ser mayor que cero");
        return DSM_ERR_CONFIG;
    }

    if (cfg->send_timeout_ms == 0) {
        DSM_LOG_ERR("SEND_TIMEOUT_MS debe ser mayor que cero");
        return DSM_ERR_CONFIG;
    }

    if (cfg->request_timeout_ms == 0) {
        DSM_LOG_ERR("REQUEST_TIMEOUT_MS debe ser mayor que cero");
        return DSM_ERR_CONFIG;
    }

    if (cfg->home_slack_permille < 1000) {
        DSM_LOG_ERR("HOME_SLACK no puede ser menor que 1.0, equivalente a 1000 por mil");
        return DSM_ERR_CONFIG;
    }

    if (cfg->request_retries < 1) {
        DSM_LOG_ERR("REQUEST_RETRIES debe ser >= 1");
        return DSM_ERR_CONFIG;
    }

    /* Cada reintento cuesta como minimo un plazo de espera de la RPC: un
     * valor sin cota convierte una sola falla de pagina en una espera de
     * minutos antes de devolver el error al llamador. */
    if (cfg->request_retries > DSM_MAX_REQUEST_RETRIES) {
        DSM_LOG_ERR("REQUEST_RETRIES no puede superar %u", DSM_MAX_REQUEST_RETRIES);
        return DSM_ERR_CONFIG;
    }

    /* RECONNECT_MIN_MS es la base del backoff exponencial y RECONNECT_MAX_MS
     * su tope: invertirlos deja el crecimiento sin sentido. */
    if (cfg->reconnect_min_ms > cfg->reconnect_max_ms) {
        DSM_LOG_ERR("RECONNECT_MIN_MS no puede superar RECONNECT_MAX_MS");
        return DSM_ERR_CONFIG;
    }

    return DSM_OK;
}

/**
 * @brief Libera los recursos de una configuración cargada.
 *
 * La estructura no tiene miembros dinámicos: todas las cadenas y arreglos son
 * de longitud fija y viven dentro de @p cfg. No hay recursos que liberar, por
 * lo que la función no realiza ninguna operación.
 */
void config_free(dsm_config_t *cfg)
{
    (void)cfg;
}

/* Rellena la etiqueta hasta 38 columnas visibles. printf cuenta bytes y los
 * acentos ocupan dos en UTF-8, así que el ancho se calcula por caracteres y no
 * con %-38s; de otro modo el separador se desplaza una columna por acento. */
static void config_dump_label(char *out, size_t cap, const char *label)
{
    size_t cols = 0;
    for (const unsigned char *p = (const unsigned char *)label; *p; p++) {
        if ((*p & 0xC0u) != 0x80u) cols++;
    }
    size_t pad = cols < 38u ? 38u - cols : 0u;
    snprintf(out, cap, "  %s%*s", label, (int)pad, "");
}

#if defined(__GNUC__) || defined(__clang__)
__attribute__((format(printf, 2, 3)))
#endif
static void config_dump_field(const char *label, const char *fmt, ...)
{
    char padded[96];
    char value[512];

    config_dump_label(padded, sizeof(padded), label);

    va_list ap;
    va_start(ap, fmt);
    vsnprintf(value, sizeof(value), fmt, ap);
    va_end(ap);

    DSM_LOG_INFO("%s : %s", padded, value);
}

void config_dump(const dsm_config_t *cfg)
{
    DSM_LOG_INFO("  Configuración cargada:");
    config_dump_field("Identificador de clúster", "0x%08X", cfg->cluster_id);
    config_dump_field("Tamaño de página", "%u bytes", cfg->page_size);
    config_dump_field("Dirección base", "0x%lX", (unsigned long)cfg->base_addr);
    config_dump_field("Tamaño de vista", "%lu bytes", (unsigned long)cfg->view_size);
    config_dump_field("Memoria por nodo", "%lu bytes", (unsigned long)cfg->node_mem);
    config_dump_field("Redundancia", "%s", cfg->redundancy ? "true" : "false");
    config_dump_field("Rango de puertos", "%u - %u", cfg->port_min, cfg->port_max);
    config_dump_field("Grupo de descubrimiento", "0x%08X", cfg->discovery_group);
    config_dump_field("Puerto de descubrimiento", "%u", cfg->discovery_port);
    config_dump_field("Latidos", "%u ms", cfg->hb_interval_ms);
    config_dump_field("Sospecha", "%u", cfg->hb_suspect);
    config_dump_field("Caído", "%u", cfg->hb_dead);
    config_dump_field("Hilos", "%u trabajadores y %u despachadores",
                      cfg->worker_threads, cfg->dispatcher_threads);
    config_dump_field("Margen de custodio", "%u.%03u",
                      cfg->home_slack_permille / 1000, cfg->home_slack_permille % 1000);
    config_dump_field("Páginas por fragmento", "%u", cfg->chunk_pages);
    config_dump_field("Capacidad de particiones distribuidas", "%u",
                      cfg->wait_pool_entries);
    config_dump_field("Directorio de salida", "%s", cfg->output_dir);
    config_dump_field("Plazo de ejecución distribuida", "%u ms", cfg->dist_timeout_ms);
    config_dump_field("Modo de proceso", "%s", cfg->client_mode ? "cliente" : "nodo");
    config_dump_field("Hash de configuración compartida", "0x%08X", cfg->shared_hash);
}
