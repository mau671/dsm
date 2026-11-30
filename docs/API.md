# API del sistema DSM

Documento de referencia del API pública definida en `include/dsm.h` y
`include/dsm_types.h`, así como del protocolo de red definido en `include/wire.h`
y `src/wire.c`. Describe cada función, sus parámetros, su valor de retorno, los
códigos de error que puede devolver y su estado real de implementación. Toda la
información corresponde al código actual de `src/`.

## Convenciones

- Todas las funciones devuelven `dsm_status_t`. `DSM_OK` (0) indica éxito; los
  valores negativos son errores.
- `dsm_strerror(st)` traduce cualquier código a texto.
- Cuando una función devuelve error no escribe en sus parámetros de salida.
- El rol del proceso se elige con la variable de entorno `DSM_NODE_MODE`, no con
  `dsm.conf`: `node` (por defecto) aporta memoria al clúster y puede ser
  custodio de páginas, mientras que `client` usa la memoria del clúster sin
  aportar ninguna y nunca es custodio. Un cliente no cuenta en
  `dsm_node_count` ni en `dsm_global_size`.
- `NODE_MEM` pertenece a cada PC y puede variar entre nodos. El `shared_hash`
  se calcula solo sobre las claves que deben coincidir: `CLUSTER_ID`,
  `PAGE_SIZE`, `BASE_ADDR`, `VIEW_SIZE`, `PORT_MIN`, `PORT_MAX`,
  `DISCOVERY_GROUP`, `DISCOVERY_PORT`, `VNODES_PER_MB`, `HOME_SLACK` y
  `REDUNDANCY`. Un archivo con distinto `NODE_MEM` y el resto igual se acepta.
- El descubrimiento es descentralizado: cada nodo anuncia su UUID, nombre, IP,
  puerto TCP, rol y páginas por UDP en `DISCOVERY_GROUP:DISCOVERY_PORT`, con
  broadcast como respaldo. No hay lista de equipos. Los anuncios válidos se
  convierten en sondas TCP `HELLO`/`WELCOME` y en `JOIN`; se rechazan si el
  `cluster_id` o el `shared_hash` no coinciden.
- `REDUNDANCY` es un booleano (`true`/`false` o `1`/`0`). Cuando está activo,
  la unión exige al menos tres nodos vivos y el número de páginas de datos por
  franja se deriva de la membresía: `K = nodos vivos - 1`, acotado a `[2, 8]`.
- La columna **Estado** indica que todas las funciones públicas declaradas en
  `include/dsm.h` están **Implementada**s y realizan la operación descrita.

## Códigos de estado (`dsm_status_t`)

| Código | Valor | Significado | Devuelto por el API pública |
|---|---:|---|---|
| `DSM_OK` | 0 | Operación exitosa | Sí |
| `DSM_ERR_CONFIG` | -1 | Error de configuración: archivo ausente, no regular, mayor a 1 MiB, línea o valor inválido, discrepancia de la configuración compartida con un par, o `REDUNDANCY=true` con menos de tres nodos vivos | `dsm_init` |
| `DSM_ERR_NOT_INIT` | -2 | El subsistema no está inicializado en este proceso | Todas salvo `dsm_init`, `dsm_is_initialized`, `dsm_strerror` |
| `DSM_ERR_MEM` | -3 | Fallo de asignación de memoria, de hilos, de semáforos, de `memfd_create`/`mmap`/`ftruncate` o de instalación de SIGSEGV | `dsm_init`, `dsm_thread_attach`, `dsm_sync` |
| `DSM_ERR_NET` | -4 | Sin puerto libre, fallo de `listen`, conexión rechazada, socket caído o apertura fallida del socket UDP de descubrimiento | `dsm_init`, `dsm_alloc`, `dsm_free`, `dsm_sync`, `dsm_lock`, `dsm_unlock`, `dsm_barrier`, `dsm_dist_launch`, `dsm_dist_collect`, `dsm_dist_verify`, `dsm_pages_global`, `dsm_html_report` |
| `DSM_ERR_TIMEOUT` | -5 | Tiempo de espera agotado (`request_timeout_ms`, `LOCK_TIMEOUT_MS`, `DIST_TIMEOUT_MS` o plazo de `dsm_wait_members`) | `dsm_sync`, `dsm_lock`, `dsm_barrier`, `dsm_dist_collect`, `dsm_dist_verify`, `dsm_wait_members` |
| `DSM_ERR_NO_SPACE` | -6 | Vista compartida sin páginas libres o sin ranuras de nodo | `dsm_init`, `dsm_alloc`, `dsm_free`, `dsm_lock`, `dsm_barrier`, `dsm_dist_register`, `dsm_dist_launch`, `dsm_pages_global`, `dsm_html_report` |
| `DSM_ERR_INVALID` | -7 | Puntero de salida NULL, tamaño cero o índice fuera de rango | `dsm_init`, `dsm_alloc`, `dsm_free`, `dsm_unlock`, `dsm_barrier`, `dsm_dist_register`, `dsm_dist_launch`, `dsm_dist_collect`, `dsm_dist_verify`, `dsm_node_id`, `dsm_node_count`, `dsm_global_size`, `dsm_stats`, `dsm_pages_global`, `dsm_html_report` |
| `DSM_ERR_NODE_DOWN` | -8 | Nodo destino fuera de la membresía activa | No (uso interno) |
| `DSM_ERR_BUSY` | -9 | Página con un fallo de página en curso, franja ocupada o coordinador sin mapa global reconstruido | `dsm_alloc`, `dsm_free`, `dsm_sync`, `dsm_lock` |
| `DSM_ERR_PROTO` | -10 | Cabecera inválida, versión incompatible, tipo inesperado o CRC32 incorrecto | `dsm_init`, `dsm_alloc` |
| `DSM_ERR_INTR` | -11 | Llamada interrumpida por señal | No |
| `DSM_ERR_AGAIN` | -12 | Recurso no disponible de inmediato; respuesta proveniente de un nodo que ya no es el coordinador vigente | `dsm_alloc`, `dsm_free` |
| `DSM_ERR_NOT_FOUND` | -13 | Sin pares en el cluster durante el descubrimiento | No (`dsm_init` lo consume para asumir el rol de primer nodo) |

## Ciclo de vida del nodo

| Función | Firma | Descripción | Parámetros | Retorno | Errores | Estado |
|---|---|---|---|---|---|---|
| `dsm_init` | `dsm_status_t dsm_init(const char *conf_path, uint64_t node_mem_override)` | Carga y valida la configuración, eleva el límite de descriptores, ignora SIGPIPE, inicializa cola de fallos, membresía, red, directorio MSI y memoria virtual (vista en la dirección base más alias RW sobre el mismo memfd), instala el manejador de SIGSEGV, arranca listener, workers, despachadores y el hilo de anuncios UDP, y ejecuta descubrimiento y unión al cluster. Sin redundancia, si no hay pares, un nodo asume la ranura 0 con época 1, mientras que un cliente falla con `DSM_ERR_NO_SPACE` porque no puede aportar la memoria que ninguna página tendría como custodio. Con `REDUNDANCY=true` la unión espera y exige al menos tres nodos vivos que aporten memoria; si no los reúne, falla con `DSM_ERR_CONFIG` y la paridad usa `K = nodos vivos - 1`, acotado a `[2, 8]`. Si ya está inicializado, no hace nada y devuelve `DSM_OK`. | `conf_path`: ruta a `dsm.conf`, `NULL` para `"dsm.conf"`.<br>`node_mem_override`: bytes de memoria física a aportar; 0 usa `NODE_MEM` del archivo, >0 lo reemplaza y valida de nuevo. Un cliente ignora este valor. | `DSM_OK` si el nodo quedó inicializado. En error, los recursos ya adquiridos se liberan y el subsistema queda sin inicializar. | `DSM_ERR_CONFIG`, `DSM_ERR_MEM`, `DSM_ERR_NET`, `DSM_ERR_PROTO`, `DSM_ERR_NO_SPACE`, `DSM_ERR_INVALID` | Implementada |
| `dsm_finalize` | `dsm_status_t dsm_finalize(void)` | Detiene el ciclo de ejecución, cierra el socket y el hilo de descubrimiento UDP, anuncia LEAVE, detiene heartbeat, despachadores y workers, cierra listener y conexiones, restaura el manejador de SIGSEGV previo, desmapea la memoria y destruye los módulos. Después, `dsm_is_initialized()` devuelve `false` y el subsistema puede inicializarse de nuevo. | Ninguno | `DSM_OK` si se finalizó. | `DSM_ERR_NOT_INIT` | Implementada |
| `dsm_is_initialized` | `bool dsm_is_initialized(void)` | Indica si existe contexto DSM activo en el proceso. | Ninguno | `true` entre un `dsm_init` exitoso y `dsm_finalize`; `false` en otro caso. | Ninguno | Implementada |

## Gestión de hilos de aplicación

| Función | Firma | Descripción | Parámetros | Retorno | Errores | Estado |
|---|---|---|---|---|---|---|
| `dsm_thread_attach` | `dsm_status_t dsm_thread_attach(void)` | Asigna al hilo una pila alternativa de 64 KiB con `sigaltstack`, necesaria para que el manejador de SIGSEGV atienda los fallos de la vista compartida. Obligatoria en todo hilo que acceda a memoria reservada con `dsm_alloc`. Si el hilo ya estaba vinculado, no hace nada y devuelve `DSM_OK`. | Ninguno | `DSM_OK` si el hilo quedó vinculado. | `DSM_ERR_NOT_INIT`, `DSM_ERR_MEM` | Implementada |
| `dsm_thread_detach` | `dsm_status_t dsm_thread_detach(void)` | Desactiva la pila alternativa (`SS_DISABLE`) y libera su memoria. Si el hilo no estaba vinculado, no hace nada y devuelve `DSM_OK`. | Ninguno | `DSM_OK` si el subsistema está inicializado. | `DSM_ERR_NOT_INIT` | Implementada |

## Memoria compartida distribuida

| Función | Firma | Descripción | Parámetros | Retorno | Errores | Estado |
|---|---|---|---|---|---|---|
| `dsm_alloc` | `dsm_status_t dsm_alloc(uint64_t size, void **out)` | Asigna un bloque contiguo de páginas en la vista compartida, redondeando `size` a páginas completas, y devuelve su dirección base. El mapa global de reservas lo mantiene el coordinador, el miembro vivo de menor ranura que aporta memoria: el coordinador busca primero en los huecos dejados por liberaciones y después avanza la marca de agua. Un nodo que no coordina envía `MSG_ALLOC_REQ` y recibe el rango en `MSG_ALLOC_RESP`; si la respuesta indica otra ranura de coordinador, reintenta una vez contra ella. Al asumir la coordinación, el nodo sincroniza el mapa con los pares vivos mediante `MSG_ALLOC_SYNC` y `MSG_ALLOC_STATE`, y rechaza la reserva con `DSM_ERR_BUSY` si no puede reconstruirlo. La operación es segura entre hilos del proceso. | `size`: bytes a reservar, mayor que 0.<br>`out`: salida con la dirección virtual base; no puede ser NULL. | `DSM_OK` en éxito. | `DSM_ERR_NOT_INIT`, `DSM_ERR_INVALID`, `DSM_ERR_NO_SPACE`, `DSM_ERR_NET`, `DSM_ERR_AGAIN`, `DSM_ERR_BUSY`, `DSM_ERR_PROTO` | Implementada |
| `dsm_free` | `dsm_status_t dsm_free(void *ptr, uint64_t size)` | Libera un bloque reservado con `dsm_alloc`. Retira cada página del protocolo de coherencia, la deja en ceros, con `PROT_NONE` y estado `I`, de modo que ninguna reserva posterior observa contenido anterior. El rango vuelve al mapa global: si el nodo coordina, entra en la lista de huecos ordenada por primera página y se fusiona con los rangos contiguos; si no, envía `MSG_FREE_REQ` y solo descarta la entrada local cuando el coordinador confirma con `MSG_FREE_RESP`. La reutilización es first-fit. | `ptr`: dirección devuelta por `dsm_alloc`, alineada a página.<br>`size`: bytes del bloque, deben redondear a las mismas páginas que la reserva original. | `DSM_OK` en éxito. | `DSM_ERR_NOT_INIT`, `DSM_ERR_INVALID`, `DSM_ERR_NO_SPACE`, `DSM_ERR_NET`, `DSM_ERR_AGAIN`, `DSM_ERR_BUSY` | Implementada |
| `dsm_sync` | `dsm_status_t dsm_sync(void)` | Recorre la tabla local y persiste las páginas en estado `M`: si el nodo es home de la página copia el contenido al marco de respaldo, y si no lo es envía `WRITEBACK` al home y espera su confirmación. Las páginas `S` e `I` no se tocan. El resultado refleja el primer fallo de persistencia encontrado, de modo que un respaldo incompleto no se reporta como éxito. | Ninguno | `DSM_OK` si todas las páginas se persistieron. | `DSM_ERR_NOT_INIT`, `DSM_ERR_NET`, `DSM_ERR_TIMEOUT`, `DSM_ERR_MEM`, `DSM_ERR_BUSY` | Implementada |

## Primitivas de sincronización distribuida

| Función | Firma | Descripción | Parámetros | Retorno | Errores | Estado |
|---|---|---|---|---|---|---|
| `dsm_lock` | `dsm_status_t dsm_lock(uint32_t lock_id)` | Adquiere el cerrojo distribuido `lock_id`. El custodio se calcula de forma determinista con el anillo de dispersión, así que todos los nodos coinciden. Si el custodio es el nodo local y el cerrojo está libre, la concesión es inmediata y sin red; si está ocupado, el solicitante entra en la cola FIFO del custodio y espera con `sem_timedwait` durante `LOCK_TIMEOUT_MS`. La propiedad se registra por hilo, de modo que solo el hilo que lo tomó puede liberarlo. | `lock_id`: identificador del cerrojo. | `DSM_OK` en éxito. | `DSM_ERR_NOT_INIT`, `DSM_ERR_BUSY`, `DSM_ERR_TIMEOUT`, `DSM_ERR_NO_SPACE`, `DSM_ERR_NET` | Implementada |
| `dsm_unlock` | `dsm_status_t dsm_unlock(uint32_t lock_id)` | Libera el cerrojo distribuido `lock_id` que el hilo llamador posee. Si el custodio es local, la concesión pasa al siguiente de la cola FIFO o el cerrojo queda libre; si es remoto, se envía `LOCK_REL` al custodio. Un hilo que no posee el cerrojo recibe `DSM_ERR_INVALID`. | `lock_id`: identificador del cerrojo. | `DSM_OK` en éxito. | `DSM_ERR_NOT_INIT`, `DSM_ERR_INVALID`, `DSM_ERR_NET` | Implementada |
| `dsm_barrier` | `dsm_status_t dsm_barrier(uint32_t barrier_id, uint32_t n)` | Barrera distribuida de `n` participantes. El custodio, calculado con el anillo de dispersión sobre un dominio distinto al de los cerrojos, cuenta los arribos y difunde `BARRIER_GO` al alcanzar el umbral. Cada espera se libera con una generación posterior a la suya, así que un aviso atrasado o duplicado no destapa una ronda futura. Los participantes esperan con `sem_timedwait` durante `LOCK_TIMEOUT_MS`. | `barrier_id`: identificador de la barrera.<br>`n`: participantes esperados en la ronda. | `DSM_OK` en éxito. | `DSM_ERR_NOT_INIT`, `DSM_ERR_INVALID`, `DSM_ERR_NO_SPACE`, `DSM_ERR_TIMEOUT`, `DSM_ERR_NET` | Implementada |

## Ejecución distribuida

El registro del kernel es local al proceso y no viaja por la red: cada nodo que deba ejecutar un `kernel_id` tiene que registrarlo. La biblioteca registra en todos los nodos el kernel de demostración `DSM_DIST_KERNEL_DEMO`, que copia un rango de la vista o lo rellena con ceros cuando `src_va` es cero.

| Función | Firma | Descripción | Parámetros | Retorno | Errores | Estado |
|---|---|---|---|---|---|---|
| `dsm_dist_register` | `dsm_status_t dsm_dist_register(uint32_t kernel_id, dsm_dist_kernel_fn fn, void *arg)` | Asocia `kernel_id` con la función `fn` y el argumento opaco `arg`. Registrar un identificador existente reemplaza su función y su argumento. La tabla es local al nodo. | `kernel_id`: identificador del kernel.<br>`fn`: función que procesa cada partición; no puede ser NULL.<br>`arg`: argumento opaco entregado a `fn`; puede ser NULL. | `DSM_OK` en éxito. | `DSM_ERR_NOT_INIT`, `DSM_ERR_INVALID`, `DSM_ERR_NO_SPACE` | Implementada |
| `dsm_dist_launch` | `dsm_status_t dsm_dist_launch(uint32_t job_id, uint32_t kernel_id, const dsm_dist_part_t *parts, uint32_t nparts, const uint32_t *workers, uint32_t nworkers, uint32_t timeout_ms)` | Registra el trabajo y reparte las particiones por turno entre los trabajadores. Despacha primero las particiones remotas y al final las locales, que ejecuta en el hilo llamador sin abrir una conexión contra su propio listener. Los identificadores de partición deben ser únicos y estar en `0..nparts-1`; los trabajadores deben ser nodos presentes, vivos y con memoria. El plazo viaja como `deadline_ms` en `MSG_DIST_RUN` y el lanzamiento no espera a que las particiones terminen. | `job_id`: identificador del trabajo, no en uso.<br>`kernel_id`: kernel registrado.<br>`parts`: arreglo de particiones.<br>`nparts`: cantidad de particiones, limitada por `WAIT_POOL_ENTRIES`.<br>`workers`: ranuras de los trabajadores.<br>`nworkers`: cantidad de trabajadores, mayor que cero.<br>`timeout_ms`: plazo incluido en la orden, mayor que cero. | `DSM_OK` si las órdenes se enviaron. | `DSM_ERR_NOT_INIT`, `DSM_ERR_INVALID`, `DSM_ERR_NO_SPACE`, `DSM_ERR_NET` | Implementada |
| `dsm_dist_collect` | `dsm_status_t dsm_dist_collect(uint32_t job_id, dsm_dist_result_t *out, uint32_t *n, uint32_t timeout_ms)` | Copia hasta la capacidad indicada por `*n` los resultados aún no recogidos, en el orden en que llegaron. Con `timeout_ms` mayor que cero espera a que haya al menos un resultado nuevo; con cero hace una consulta no bloqueante. Una capacidad cero con plazo cero devuelve `DSM_OK` y `*n` en cero. | `job_id`: trabajo lanzado.<br>`out`: arreglo de resultados.<br>`n`: capacidad de entrada y cantidad escrita de salida.<br>`timeout_ms`: espera máxima. | `DSM_OK` en éxito, incluso sin resultados nuevos. | `DSM_ERR_NOT_INIT`, `DSM_ERR_INVALID`, `DSM_ERR_TIMEOUT`, `DSM_ERR_NET` | Implementada |
| `dsm_dist_verify` | `dsm_status_t dsm_dist_verify(uint32_t job_id, uint64_t expected_crc32, bool *ok)` | Espera a que el trabajo tenga todas sus particiones, con el plazo de `DIST_TIMEOUT_MS`, exige que todas hayan concluido con `status == 0` y compara el XOR de los CRC32 de las particiones con `expected_crc32` (`*ok` es `true` solo si ambas condiciones se cumplen). | `job_id`: trabajo lanzado.<br>`expected_crc32`: CRC32 agregado esperado.<br>`ok`: salida con el resultado de la comparación; no puede ser NULL. | `DSM_OK` si la comparación se completó, con independencia de `*ok`. | `DSM_ERR_NOT_INIT`, `DSM_ERR_INVALID`, `DSM_ERR_TIMEOUT`, `DSM_ERR_NET` | Implementada |

## Consultas y diagnóstico

| Función | Firma | Descripción | Parámetros | Retorno | Errores | Estado |
|---|---|---|---|---|---|---|
| `dsm_node_id` | `dsm_status_t dsm_node_id(uint32_t *out)` | Escribe la ranura del nodo local en la membresía (0..`MAX_NODES`-1). | `out`: salida; no puede ser NULL. | `DSM_OK` en éxito. | `DSM_ERR_NOT_INIT`, `DSM_ERR_INVALID` | Implementada |
| `dsm_node_count` | `dsm_status_t dsm_node_count(uint32_t *out)` | Cuenta las ranuras presentes de la membresía cuyo estado no es `DSM_NODE_DEAD` (es decir, ALIVE y SUSPECT) y que aportan memoria. Incluye al nodo local y excluye a los clientes, de modo que lanzar una aplicación no altera el conteo. | `out`: salida; no puede ser NULL. | `DSM_OK` en éxito. | `DSM_ERR_NOT_INIT`, `DSM_ERR_INVALID` | Implementada |
| `dsm_wait_members` | `dsm_status_t dsm_wait_members(uint32_t min_nodes, uint32_t timeout_ms)` | Comprueba `dsm_node_count()` y, mientras no se alcance `min_nodes`, duerme en una condición de membresía que se señaliza al publicarse una ranura, registrarse una unión, recibirse `JOIN_ACK` o procesarse una baja, reevaluando el conteo en cada aviso hasta cumplir o vencer `timeout_ms`. | `min_nodes`: cantidad mínima de nodos vivos que aportan memoria.<br>`timeout_ms`: plazo máximo de espera en milisegundos. | `DSM_OK` si el conteo alcanzó `min_nodes`. | `DSM_ERR_NOT_INIT`, `DSM_ERR_TIMEOUT` | Implementada |
| `dsm_global_size` | `dsm_status_t dsm_global_size(uint64_t *out)` | Suma las páginas aportadas por los nodos presentes y no muertos (ALIVE y SUSPECT), sin contar a los clientes, y multiplica por el tamaño de página configurado. | `out`: salida en bytes; no puede ser NULL. | `DSM_OK` en éxito. | `DSM_ERR_NOT_INIT`, `DSM_ERR_INVALID` | Implementada |
| `dsm_stats` | `dsm_status_t dsm_stats(dsm_stats_t *out)` | Sobrescribe `out` con los contadores acumulados del nodo (tráfico, fallos, invalidaciones, paridad, ejecución distribuida y latidos perdidos) y el conteo actual de páginas locales en estado M, S e I. Los valores previos de `out` se descartan. | `out`: estructura de salida; no puede ser NULL. | `DSM_OK` en éxito. | `DSM_ERR_NOT_INIT`, `DSM_ERR_INVALID` | Implementada |
| `dsm_pages_global` | `dsm_status_t dsm_pages_global(uint32_t first, uint32_t max, char *out, size_t cap)` | Escribe una tabla de texto con las páginas materializadas del cluster: identificador, home, proceso que reservó la página, orden dentro del bloque, copyset y franja de paridad. Consulta la tabla local y la de cada nodo remoto presente. | `first`: índice de la primera página incluida.<br>`max`: cantidad máxima de filas.<br>`out`: búfer de salida; no puede ser NULL.<br>`cap`: capacidad del búfer, mayor que cero. | `DSM_OK` en éxito. | `DSM_ERR_NOT_INIT`, `DSM_ERR_INVALID`, `DSM_ERR_NO_SPACE`, `DSM_ERR_NET` | Implementada |
| `dsm_html_report` | `dsm_status_t dsm_html_report(const char *out_dir)` | Genera un archivo HTML por nodo presente y un archivo global resumen en `out_dir`. El archivo de cada nodo describe sus páginas materializadas con el estado MSI, el home, el proceso que las reservó, el orden dentro del bloque, el copyset y la franja de paridad; el global agrega las tablas de todos los nodos sin el estado local y lista a los clientes con su rol. El directorio se crea si no existe. | `out_dir`: directorio de destino; `NULL` o cadena vacía usan `OUTPUT_DIR`. | `DSM_OK` en éxito. | `DSM_ERR_NOT_INIT`, `DSM_ERR_INVALID`, `DSM_ERR_NO_SPACE`, `DSM_ERR_NET` | Implementada |
| `dsm_strerror` | `const char *dsm_strerror(dsm_status_t st)` | Devuelve la descripción estática en español del código. Para valores desconocidos devuelve `"Error desconocido"`. La cadena no debe liberarse ni modificarse. | `st`: código a describir. | Puntero a cadena estática de solo lectura; nunca NULL. | Ninguno | Implementada |
| `dsm_debug_dump_fd` | `dsm_status_t dsm_debug_dump_fd(int fd)` | Escribe al descriptor las líneas con ranura y época del nodo, dirección base y tamaño de la vista, y cantidad de nodos activos. Los errores de escritura no se detectan. | `fd`: descriptor abierto para escritura (por ejemplo `STDERR_FILENO`). | `DSM_OK` si está inicializado. | `DSM_ERR_NOT_INIT` | Implementada |

## Tipos públicos

### `dsm_status_t`
Códigos de retorno del API. Detalle en la tabla de códigos de estado.

### `dsm_page_state_t` — estado MSI local
| Valor | Número | Significado |
|---|---:|---|
| `DSM_PAGE_I` | 0 | Invalid: página ausente o no válida localmente; el acceso genera fallo. |
| `DSM_PAGE_S` | 1 | Shared: presente en modo lectura, compartible con otros nodos. |
| `DSM_PAGE_M` | 2 | Modified: única copia válida, local y modificada. |
| `DSM_PAGE_IS_PEND` | 3 | Invalid-Shared pendiente: se pidió copia de lectura y se espera respuesta del home. |
| `DSM_PAGE_IM_PEND` | 4 | Invalid-Modified pendiente: se pidió escritura desde I y se espera respuesta. |
| `DSM_PAGE_SM_PEND` | 5 | Shared-Modified pendiente: se pidió escritura desde S y se espera la invalidación de las demás copias. |

Los valores numéricos viajan en los mensajes del protocolo: no reordenar.

### `dsm_dir_state_t` — estado en el directorio del home
| Valor | Número | Significado |
|---|---:|---|
| `DSM_DIR_UNCACHED` | 0 | Ningún nodo conserva copia; el home es la única fuente. |
| `DSM_DIR_SHARED` | 1 | Varios nodos conservan copias de lectura; el home tiene el contenido válido. |
| `DSM_DIR_MODIFIED` | 2 | Un nodo concreto posee la copia modificada; el home no tiene el contenido actualizado. |

### `dsm_node_state_t` — estado de membresía
| Valor | Número | Significado |
|---|---:|---|
| `DSM_NODE_ALIVE` | 1 | Responde a los heartbeats y participa del cluster. |
| `DSM_NODE_SUSPECT` | 2 | Dejó de responder pero aún no se le declara muerto. |
| `DSM_NODE_DEAD` | 3 | Se retiró o fue declarado muerto; su ranura queda libre. |

### `dsm_status_code_t` — diagnóstico de mensajes
Códigos que viajan en el campo `status` de la cabecera de los mensajes. No son
valores de retorno del API pública.

| Valor | Número | Significado |
|---|---:|---|
| `DSM_ST_OK` | 0 | Sin condición de rechazo. |
| `DSM_ST_STALE_EPOCH` | 1 | Mensaje de una época anterior a la vigente. |
| `DSM_ST_NOT_HOME` | 2 | El receptor no es el home de la página. |
| `DSM_ST_NOT_CLUSTER` | 3 | El emisor no pertenece al cluster indicado. |
| `DSM_ST_BAD_STATE` | 4 | La página no admite la transición solicitada. |
| `DSM_ST_BUSY` | 5 | Recurso ocupado por otra operación. |
| `DSM_ST_SLOT_TAKEN` | 6 | La ranura ya está asignada a otro nodo. |
| `DSM_ST_NO_SPACE` | 7 | Sin páginas o ranuras disponibles. |
| `DSM_ST_CONFIG_MISMATCH` | 8 | `shared_hash` distinto entre pares. |
| `DSM_ST_NODE_DOWN` | 9 | El dueño de una copia modificada murió antes de devolverla; el estado es terminal hasta que la recuperación reasigne la página. |
| `DSM_ST_INVALID` | 10 | Un participante anunció un parámetro distinto del fijado por el custodio. |

### Banderas de cabecera
| Bandera | Valor | Significado |
|---|---:|---|
| `DSM_FLAG_WANT_DATA` | `1u << 0` | El emisor solicita el contenido de la página junto con la respuesta. |
| `DSM_FLAG_HAS_DATA` | `1u << 1` | El mensaje transporta el contenido de una página en su carga útil. |
| `DSM_FLAG_UPGRADE` | `1u << 2` | La solicitud pide permiso de escritura (ascenso de permiso). |
| `DSM_FLAG_RETRY` | `1u << 3` | El mensaje es un reintento de una solicitud anterior. |
| `DSM_FLAG_PROBE` | `1u << 4` | Sonda de descubrimiento, sonda de página al cambiar el custodio, o acuse sobre `MSG_LOCK_REL` / `MSG_BARRIER_GO`. |
| `DSM_FLAG_TRANSFER` | `1u << 5` | `WRITEBACK` de traspaso de home: persiste el respaldo sin emitir delta de paridad, porque el contenido no cambia, solo su custodio. |

### Protocolo de red (`include/wire.h` y `src/wire.c`)

Toda trama TCP comienza con una cabecera fija serializada campo por campo en **56 bytes** (`DSM_HDR_LEN = 56`, `DSM_MAGIC = 0x44534D32` `"DSM2"`, `DSM_PROTO_VERSION = 2`), seguida de entre `0` y `DSM_MAX_PAYLOAD` (`1 MiB`) bytes de carga útil protegidos por un CRC32 IEEE 802.3 (`0xEDB88320`) calculado sobre la cabecera con `crc32=0` y la carga útil completa:

| Desplazamiento | Campo | Tipo en red | Significado |
|---:|---|---|---|
| `0` | `magic` | `uint32_t` | `0x44534D32` (`"DSM2"`) |
| `4` | `cluster_id` | `uint32_t` | Identificador del clúster (`CLUSTER_ID`) |
| `8` | `proto_version` | `uint16_t` | `2` (`DSM_PROTO_VERSION`) |
| `10` | `type` | `uint16_t` | Código de mensaje (`enum dsm_msg_type`) |
| `12` | `epoch` | `uint64_t` | Época de membresía o de sincronización (`sync.epoch`) |
| `20` | `src_slot` | `uint32_t` | Ranura origen (`DSM_SLOT_NONE` en clientes efímeros como `dsmctl`) |
| `24` | `dst_slot` | `uint32_t` | Ranura destino |
| `28` | `req_id` | `uint32_t` | Identificador de transacción/correlación |
| `32` | `page_id` | `uint32_t` | Página, ranura afectada (`NODE_DOWN`), `lock_id`, `barrier_id` o `part_id` |
| `36` | `tseq` | `uint32_t` | Secuencia de transacción MSI del home |
| `40` | `data_version` | `uint32_t` | Versión de datos de página o franja RAID |
| `44` | `access` | `uint8_t` | `DSM_ACCESS_READ` (`0`) o `DSM_ACCESS_WRITE` (`1`) |
| `45` | `flags` | `uint8_t` | Máscara de banderas `DSM_FLAG_*` |
| `46` | `status` | `uint16_t` | Código `dsm_status_code_t` |
| `48` | `payload_len` | `uint32_t` | Longitud de la carga útil en bytes (`<= DSM_MAX_PAYLOAD`) |
| `52` | `crc32` | `uint32_t` | CRC32 IEEE 802.3 de cabecera (con `crc32=0`) + carga útil |

Además de las tramas TCP, el descubrimiento UDP utiliza `discovery_wire_t` (`DSM_DISCOVERY_WIRE_LEN = 80` bytes: `magic[4]`, `proto_version[2]`, `cluster_id[4]`, `shared_hash[4]`, `uuid[16]`, `name[32]`, `ip[4]`, `port[2]`, `mem_pages[4]`, `slot[4]`, `role[1]`, `reserved[3]`).

A continuación se documentan los **44 mensajes** de `enum dsm_msg_type` (`0x01`..`0x7F`), indicando su uso, los parámetros de cabecera relevantes, la entrada/salida de carga útil validada por `wire_payload_ok()` y los códigos de error o rechazo (`dsm_status_code_t` / `MSG_NACK`).

#### Descubrimiento, membresía y traspaso de custodia (`0x01`–`0x0B`)

| Mensaje | Código | Cabecera y carga útil | Uso, entrada/salida y errores / NACK |
|---|---:|---|---|
| `MSG_HELLO` | `0x01` | `flags=DSM_FLAG_PROBE`, `payload_len=20` (`uuid[16] + shared_hash[4]`) | **Uso**: sonda TCP inicial hacia un par descubierto por UDP.<br>**Entrada**: `20 B` exactos (`wire_payload_ok`).<br>**Salida**: `MSG_WELCOME` en la misma conexión.<br>**Errores**: si `shared_hash` no coincide devuelve `MSG_WELCOME` con `hdr.status=DSM_ST_CONFIG_MISMATCH`; si falla el empaquetado devuelve `DSM_ST_NO_SPACE`. Tramas inválidas cierran el socket sin respuesta. |
| `MSG_WELCOME` | `0x02` | `epoch`, `src_slot`, `dst_slot`, `status`, `payload_len` (`32..DSM_MAX_PAYLOAD`, máx. `DSM_WELCOME_WIRE_MAX`) | **Uso**: respuesta a `MSG_HELLO` o réplica no solicitada de membresía y mapa global.<br>**Salida**: `welcome_t` serializado (`epoch[8]`, `origin_uuid[16]`, `count[4]`, `count * membership_wire_t` de `36 B`, `alloc_count[4]`, `alloc_count * alloc_rec_t` de `24 B` con `reserved` en `DSM_ALLOC_REC_LIVE=0`, `HOLE=1`, `WATERMARK=2`).<br>**Errores**: `hdr.status` = `DSM_ST_OK`, `DSM_ST_CONFIG_MISMATCH` o `DSM_ST_NO_SPACE`. |
| `MSG_JOIN` | `0x03` | `src_slot`, `dst_slot`, `epoch`, `payload_len=36` (`membership_wire_t`) | **Uso**: solicitud de unión al clúster en la ranura reclamada.<br>**Entrada**: `36 B` exactos (`uuid[16]`, `ip[4]`, `port[2]`, `slot[1]`, `state[1]`, `incarnation[8]`, `mem_pages[4]`; `mem_pages=0` identifica un cliente).<br>**Salida**: `MSG_JOIN_ACK` y réplica `MSG_WELCOME` al clúster.<br>**NACK**: `MSG_NACK` con `DSM_ST_NO_SPACE` (`slot >= MAX_NODES`), `DSM_ST_BUSY` (ranura provisional con desempate por UUID) o `DSM_ST_SLOT_TAKEN` (ranura ocupada por otro UUID). |
| `MSG_JOIN_ACK` | `0x04` | `src_slot`, `dst_slot`, `epoch`, `req_id`, `status=DSM_ST_OK`, `payload_len=0` | **Uso**: confirmación de registro de ranura en el par receptor.<br>**Salida**: `0 B` (`wire_payload_ok` exige `0`). El solicitante adopta la `epoch` si es mayor, despierta esperas de membresía y envía `MSG_HEARTBEAT`.<br>**Errores**: en rechazo se envía `MSG_NACK` en su lugar. |
| `MSG_HEARTBEAT` | `0x05` | `src_slot`, `dst_slot`, `epoch`, `payload_len=48` (estándar) o `12` | **Uso**: latido periódico de vivacidad y propagación de páginas libres e identidad.<br>**Entrada**: `12 B` (`incarnation[8] + free_pages[4]`) o `48 B` (`12 B + membership_wire_t` de `36 B` para incorporar ranuras cuyo `JOIN` se perdió).<br>**Salida**: unidireccional sin respuesta; reinicia `missed_hb` o promueve `SUSPECT -> ALIVE`.<br>**Errores**: ninguno en el cable. |
| `MSG_LEAVE` | `0x06` | `src_slot`, `dst_slot`, `epoch`, `payload_len=0` | **Uso**: anuncio de salida ordenada durante `dsm_finalize()`.<br>**Entrada**: `0 B` (`wire_payload_ok` acepta `0` o `28 B`).<br>**Salida**: unidireccional sin respuesta; marca `src_slot` como `DSM_NODE_DEAD` y encola la recuperación de baja.<br>**Errores**: ninguno. |
| `MSG_NODE_DOWN` | `0x07` | `src_slot`, `dst_slot`, `page_id=dead_slot`, `payload_len=0` | **Uso**: notificación de caída de un nodo dictaminado `DEAD` por latidos (y evento interno de recuperación en workers).<br>**Entrada**: `0 B` (`wire_payload_ok` acepta `0` o `28 B`).<br>**Salida**: unidireccional sin respuesta; cierra `dead_slot` en membresía y encola la recuperación.<br>**Errores**: ninguno. |
| `MSG_PAGE_MOVE` | `0x0A` | `src_slot`, `dst_slot`, `req_id`, `page_id`, `tseq`, `access=READ`, `flags=DSM_FLAG_HAS_DATA`, `payload_len=page_size` | **Uso**: traslado de copia y custodia de página al nuevo `home` tras baja (`msi_on_node_down`) o reconstrucción RAID.<br>**Entrada**: `page_size` bytes (`page_size != 0 && len == page_size`).<br>**Salida**: persiste en respaldo, instala en `S` y responde `MSG_PAGE_MOVE_ACK`.<br>**Errores**: `MSG_PAGE_MOVE_ACK` con `DSM_ST_NOT_HOME` o `DSM_ST_NO_SPACE`. |
| `MSG_PAGE_MOVE_ACK` | `0x0B` | `src_slot`, `dst_slot`, `req_id`, `page_id`, `status`, `payload_len=0` | **Uso**: confirmación de `MSG_PAGE_MOVE`.<br>**Salida**: `0 B` (`wire_payload_ok` exige `0`).<br>**Errores**: `hdr.status` = `DSM_ST_OK`, `DSM_ST_NOT_HOME` o `DSM_ST_NO_SPACE`. |

#### Coherencia MSI (`0x10`–`0x18`)

| Mensaje | Código | Cabecera y carga útil | Uso, entrada/salida y errores / NACK |
|---|---:|---|---|
| `MSG_PAGE_REQUEST` | `0x10` | `src_slot`, `dst_slot`, `req_id`, `page_id`, `tseq=seen_tseq`, `access` (`0=READ`/`1=WRITE`), `flags` (`DSM_FLAG_WANT_DATA` o `DSM_FLAG_PROBE \| DSM_FLAG_WANT_DATA`), `payload_len=0` | **Uso**: petición de copia al `home` por fallo de página, o sonda (`DSM_FLAG_PROBE`) a un par tras relevo de `home`.<br>**Entrada**: `0 B` (`wire_payload_ok` exige `0`).<br>**Salida**: `MSG_PAGE_DATA` (lectura/sonda) o `MSG_GRANT` (escritura).<br>**NACK**: `MSG_NACK` con `DSM_ST_NOT_HOME`, `DSM_ST_BUSY`, `DSM_ST_NODE_DOWN` (dueño en `M` caído), o en sondas `DSM_ST_BAD_STATE` / `DSM_ST_NO_SPACE`. |
| `MSG_PAGE_DATA` | `0x11` | `src_slot`, `dst_slot`, `req_id`, `page_id`, `tseq`, `data_version`, `status=DSM_ST_OK`, `payload_len=page_size` | **Uso**: respuesta de lectura o sonda con el contenido vigente de la página.<br>**Salida**: `page_size` bytes (`page_size != 0 && len == page_size`). Instala la página en `S` (`PROT_READ`) y actualiza `tseq_seen`.<br>**Errores**: respuestas con `tseq` obsoleto se descartan; en error se envía `MSG_NACK`. |
| `MSG_GRANT` | `0x12` | `src_slot`, `dst_slot`, `req_id`, `page_id`, `tseq`, `data_version`, `flags=DSM_FLAG_HAS_DATA` (si lleva datos), `status=DSM_ST_OK`, `payload_len=page_size` o `0` | **Uso**: concesión de permiso exclusivo de escritura (`M`) tras degradar dueño previo e invalidar copias remotas.<br>**Salida**: `page_size` bytes si `DSM_FLAG_HAS_DATA`, o `0 B`. Pasa a `M` (`PROT_READ \| PROT_WRITE`) y actualiza `tseq_seen`.<br>**Errores**: en fallo del home se responde `MSG_NACK` en su lugar. |
| `MSG_INVALIDATE` | `0x13` | `src_slot`, `dst_slot`, `req_id=txn`, `page_id`, `tseq`, `access=WRITE`, `payload_len=0` | **Uso**: orden del `home` a los nodos del `copyset` para invalidar copias de lectura antes de conceder `M` o liberar un bloque.<br>**Entrada**: `0 B` (`wire_payload_ok` exige `0`).<br>**Salida**: actualiza `tseq_seen`, aplica `PROT_NONE` (`DSM_PAGE_I`), incrementa `invalidations` y responde `MSG_INVALIDATE_ACK`.<br>**Errores**: ninguno. |
| `MSG_INVALIDATE_ACK` | `0x14` | `src_slot`, `dst_slot`, `req_id=txn`, `page_id`, `status=DSM_ST_OK`, `payload_len=0` | **Uso**: confirmación de invalidación local completada.<br>**Salida**: `0 B` (o `page_size` bytes si `DSM_FLAG_HAS_DATA`, según `wire_payload_ok`).<br>**Errores**: ninguno. |
| `MSG_DOWNGRADE` | `0x15` | `src_slot`, `dst_slot=owner`, `req_id=txn`, `page_id`, `tseq`, `access`, `flags=DSM_FLAG_HAS_DATA`, `payload_len=0` | **Uso**: solicitud del `home` al dueño de `M` para degradarse a `S` (`PROT_READ`) y entregar la copia modificada.<br>**Entrada**: `0 B` (`wire_payload_ok` exige `0`).<br>**Salida**: `MSG_DOWNGRADE_ACK`.<br>**Errores**: estado en `MSG_DOWNGRADE_ACK.hdr.status` (`DSM_ST_BUSY`, `DSM_ST_BAD_STATE`, `DSM_ST_NO_SPACE`). |
| `MSG_DOWNGRADE_ACK` | `0x16` | `src_slot`, `dst_slot`, `req_id=txn`, `page_id`, `tseq`, `status`, `flags=DSM_FLAG_HAS_DATA` (si lleva datos), `payload_len=page_size` o `0` | **Uso**: respuesta del dueño degradado con el contenido de la página o motivo de rechazo.<br>**Salida**: `page_size` bytes si `DSM_FLAG_HAS_DATA`, o `0 B`.<br>**Errores**: `hdr.status` = `DSM_ST_OK`, `DSM_ST_BUSY`, `DSM_ST_BAD_STATE` o `DSM_ST_NO_SPACE`. |
| `MSG_WRITEBACK` | `0x17` | `src_slot`, `dst_slot=home`, `req_id`, `page_id`, `tseq`, `access=WRITE`, `flags=DSM_FLAG_HAS_DATA` (`\| DSM_FLAG_TRANSFER`), `payload_len=page_size` | **Uso**: persistencia de página `M` en el respaldo del `home` (`dsm_sync`, `dsm_free`) o traspaso de custodia con `DSM_FLAG_TRANSFER`.<br>**Entrada**: `page_size` bytes (`page_size != 0 && len == page_size`).<br>**Salida**: persiste respaldo (con delta de paridad salvo si lleva `DSM_FLAG_TRANSFER`) y responde `MSG_WRITEBACK_ACK`.<br>**Errores**: `MSG_WRITEBACK_ACK` con `DSM_ST_NOT_HOME`, `DSM_ST_BUSY` o `DSM_ST_NO_SPACE`. |
| `MSG_WRITEBACK_ACK` | `0x18` | `src_slot`, `dst_slot`, `req_id`, `page_id`, `status`, `payload_len=0` | **Uso**: confirmación de persistencia de `MSG_WRITEBACK`.<br>**Salida**: `0 B` (`wire_payload_ok` exige `0`).<br>**Errores**: `hdr.status` = `DSM_ST_OK`, `DSM_ST_NOT_HOME`, `DSM_ST_BUSY` o `DSM_ST_NO_SPACE`. |

#### Redundancia con paridad RAID (`0x20`–`0x27`)

| Mensaje | Código | Cabecera y carga útil | Uso, entrada/salida y errores / NACK |
|---|---:|---|---|
| `MSG_PARITY_DELTA` | `0x20` | `src_slot`, `dst_slot=parity_slot`, `req_id`, `page_id`, `data_version`, `payload_len=4 + page_size` | **Uso**: envía al custodio de paridad el delta XOR de una escritura o el marco reconstruido.<br>**Entrada**: `parity_delta_wire_t` (`stripe_id[4]`) + `delta[page_size]` (`wire_payload_ok` exige `len == 4 + page_size` y `page_size <= DSM_MAX_PAYLOAD - 4`).<br>**Salida**: `MSG_PARITY_ACK`.<br>**Errores**: `MSG_PARITY_ACK.hdr.status` = `DSM_ST_NOT_HOME` (franja/custodio incorrecto o marco sin instalar), `DSM_ST_BAD_STATE` (versión inesperada), `DSM_ST_NO_SPACE`. |
| `MSG_PARITY_ACK` | `0x21` | `src_slot`, `dst_slot`, `req_id`, `page_id`, `data_version`, `status`, `payload_len=4` (`wire_word_t`) | **Uso**: acuse de aplicación del delta sobre la franja.<br>**Salida**: `4 B` (`stripe_id` en orden de red; `wire_payload_ok` exige `4`).<br>**Errores**: `hdr.status` = `DSM_ST_OK`, `DSM_ST_NOT_HOME`, `DSM_ST_BAD_STATE` o `DSM_ST_NO_SPACE`. |
| `MSG_STRIPE_PUT` | `0x22` | `src_slot`, `dst_slot=parity_slot`, `req_id`, `page_id=data_page[0]`, `data_version`, `payload_len=76` (`stripe_wire_t`) | **Uso**: instala metadatos de franja en un nuevo custodio de paridad durante la reconstrucción.<br>**Entrada**: `76 B` (`stripe_id[4]`, `k[1]`, `reserved[3]`, `parity_slot[4]`, `data_page[32]`, `data_slot[32]`).<br>**Salida**: deja la franja en `DSM_STRIPE_INSTALL` y responde `MSG_STRIPE_PUT_ACK`.<br>**Errores**: `MSG_STRIPE_PUT_ACK.hdr.status` = `DSM_ST_BAD_STATE`, `DSM_ST_NOT_HOME` o `DSM_ST_NO_SPACE`. |
| `MSG_STRIPE_PUT_ACK` | `0x23` | `src_slot`, `dst_slot`, `req_id`, `page_id`, `data_version`, `status`, `payload_len=4` (`wire_word_t`) | **Uso**: confirmación de instalación de franja.<br>**Salida**: `4 B` (`stripe_id`; `wire_payload_ok` exige `4`).<br>**Errores**: `hdr.status` = `DSM_ST_OK`, `DSM_ST_BAD_STATE`, `DSM_ST_NOT_HOME` o `DSM_ST_NO_SPACE`. |
| `MSG_STRIPE_READ` | `0x24` | `src_slot`, `dst_slot`, `req_id`, `page_id`, `data_version`, `payload_len=8` (`stripe_read_wire_t`) | **Uso**: solicita a un miembro de la franja una página de datos o el marco de paridad para reconstrucción XOR.<br>**Entrada**: `8 B` (`stripe_id[4]`, `kind[1]` [`DATA` o `PARITY`], `reserved[3]`).<br>**Salida**: `MSG_STRIPE_DATA`.<br>**Errores**: `MSG_STRIPE_DATA.hdr.status` = `DSM_ST_NOT_HOME` o `DSM_ST_NO_SPACE`. |
| `MSG_STRIPE_DATA` | `0x25` | `src_slot`, `dst_slot`, `req_id`, `page_id`, `data_version`, `flags=DSM_FLAG_HAS_DATA`, `status`, `payload_len=page_size` | **Uso**: entrega el bloque de datos o paridad solicitado por `MSG_STRIPE_READ`.<br>**Salida**: `page_size` bytes (`page_size != 0 && len == page_size`).<br>**Errores**: `hdr.status` = `DSM_ST_OK`, `DSM_ST_NOT_HOME` o `DSM_ST_NO_SPACE`. |
| `MSG_STATE_REPORT` | `0x26` | `src_slot`, `dst_slot`, `req_id=0`, `page_id`, `data_version`, `status=DSM_ST_OK`, `payload_len=4` (`wire_word_t`) | **Uso**: notifica a los miembros vivos de una franja que pasó a `DSM_STRIPE_DEGRADED` por una caída.<br>**Entrada**: `4 B` (`stripe_id`; `wire_payload_ok` exige `4`).<br>**Salida**: unidireccional sin respuesta.<br>**Errores**: ninguno. |
| `MSG_DIR_DONE` | `0x27` | `src_slot`, `dst_slot`, `req_id=0`, `page_id`, `data_version=0`, `status=DSM_ST_OK`, `payload_len=4` (`wire_word_t`) | **Uso**: señala al nuevo `home` o miembros de franja que la reconstrucción concluyó y reactiva la franja (`DSM_STRIPE_ACTIVE`).<br>**Entrada**: `4 B` (`stripe_id`; `wire_payload_ok` exige `4`).<br>**Salida**: unidireccional sin respuesta.<br>**Errores**: ninguno. |

#### Primitivas de sincronización distribuida (`0x30`–`0x37`)

| Mensaje | Código | Cabecera y carga útil | Uso, entrada/salida y errores / NACK |
|---|---:|---|---|
| `MSG_LOCK_REQ` | `0x30` | `src_slot`, `dst_slot=home`, `req_id`, `page_id=lock_id`, `epoch=sync.epoch`, `payload_len=0` | **Uso**: solicitud de adquisición de cerrojo enviada al custodio en el anillo.<br>**Entrada**: `0 B` (`wire_payload_ok` exige `0`).<br>**Salida**: `MSG_LOCK_GRANT` inmediato o encolado en FIFO.<br>**NACK**: `MSG_NACK` con `DSM_ST_NO_SPACE` (tabla llena) o `DSM_ST_BUSY` (cola del cerrojo llena). |
| `MSG_LOCK_GRANT` | `0x31` | `src_slot=home`, `dst_slot`, `req_id`, `page_id=lock_id`, `epoch=sync.epoch`, `payload_len=0` | **Uso**: concesión de propiedad de cerrojo al solicitante.<br>**Salida**: `0 B` (`wire_payload_ok` exige `0`). El receptor acusa con `MSG_LOCK_REL \| DSM_FLAG_PROBE` (o libera con `MSG_LOCK_REL` sin bandera si es huérfana). Descarta épocas obsoletas.<br>**Errores**: ninguno. |
| `MSG_LOCK_REL` | `0x32` | `src_slot`, `dst_slot=home`, `req_id`, `page_id=lock_id`, `epoch=sync.epoch`, `flags=0` o `DSM_FLAG_PROBE`, `payload_len=0` | **Uso**: liberación de cerrojo (`flags=0`) o acuse de `MSG_LOCK_GRANT` (`flags=DSM_FLAG_PROBE`).<br>**Entrada**: `0 B` (`wire_payload_ok` exige `0`).<br>**Salida**: sin `PROBE`, libera y entrega el turno al siguiente en FIFO; con `PROBE`, completa la espera de acuse.<br>**Errores**: ninguno. |
| `MSG_BARRIER_ARRIVE` | `0x33` | `src_slot`, `dst_slot=home`, `req_id`, `page_id=barrier_id`, `epoch=sync.epoch`, `payload_len=8` | **Uso**: registro de arribo de un participante a una barrera distribuida.<br>**Entrada**: `8 B` (`n[4] + generation[4]`; `wire_payload_ok` exige `8`).<br>**Salida**: al llegar el participante `n`, difunde `MSG_BARRIER_GO`.<br>**NACK**: `MSG_NACK` con `DSM_ST_INVALID` (`n == 0` o distinto del umbral fijado) o `DSM_ST_BAD_STATE` (sin ranuras de barrera). |
| `MSG_BARRIER_GO` | `0x34` | `src_slot`, `dst_slot`, `req_id`, `page_id=barrier_id`, `epoch=sync.epoch`, `flags=0` o `DSM_FLAG_PROBE`, `payload_len=4` | **Uso**: difusión de cierre de barrera (`flags=0`) o acuse de recibo del participante (`flags=DSM_FLAG_PROBE`).<br>**Salida/Entrada**: `4 B` (`generation[4]`; `wire_payload_ok` exige `4`). Libera esperas anteriores a `gen + 1`.<br>**Errores**: ninguno. |
| `MSG_LOCK_MIGRATE` | `0x36` | `src_slot`, `dst_slot`, `epoch=sync.epoch`, `payload_len=12` (`lock_migrate_wire_t`) | **Uso**: difusión al detectarse una baja para congelar concesiones y recolectar el estado de cerrojos.<br>**Entrada**: `12 B` (`epoch[8] + dead_slot[4]`; `wire_payload_ok` exige `12`).<br>**Salida**: cada nodo responde con `MSG_LOCK_STATE` a los custodios vigentes.<br>**Errores**: épocas anteriores o bajas repetidas se descartan. |
| `MSG_LOCK_STATE` | `0x37` | `src_slot`, `dst_slot=home`, `epoch=sync.epoch`, `payload_len=20 + count*12` | **Uso**: informe de cerrojos poseídos (`owner=1`) y esperas en vuelo (`owner=0`) hacia su custodio tras `MSG_LOCK_MIGRATE`.<br>**Entrada**: `lock_state_wire_t` (`20 B`: `epoch[8]`, `dead_slot[4]`, `slot[4]`, `count[4]`) + `count` registros `lock_state_rec_t` (`12 B` c/u: `lock_id[4]`, `req_id[4]`, `owner[1]`, `reserved[3]`), `count <= 512` (`DSM_LOCK_STATE_MAX_RECS`).<br>**Salida**: unidireccional sin respuesta; reconstruye las tablas y reanuda la entrega.<br>**Errores**: registros inválidos o de época menor se descartan. |

#### Consultas de diagnóstico (`0x40`–`0x41`)

| Mensaje | Código | Cabecera y carga útil | Uso, entrada/salida y errores / NACK |
|---|---:|---|---|
| `MSG_QUERY_REQ` | `0x40` | `src_slot` (`DSM_SLOT_NONE` en `dsmctl`), `dst_slot`, `req_id`, `payload_len=12` (o `12 + path_len`) | **Uso**: petición de diagnóstico sobre socket TCP efímero (`dsmctl`, `dsm_pages_global`, `dsm_html_report`).<br>**Entrada**: `query_req_t` (`12 B`: `kind[1]` en `0..5` [`NODES`, `STATS`, `PAGES`, `DIR`, `ALLOC`, `HTML`], `scope[1]` [`LOCAL=0`/`GLOBAL=1`], `reserved[2]`, `first[4]`, `max[4]`) + ruta opcional (`<= 256 B`) para `DSM_QUERY_HTML`. Sujeto al tope general `<= DSM_MAX_PAYLOAD`.<br>**Salida**: `MSG_QUERY_RESP` en la misma conexión.<br>**Errores**: `MSG_QUERY_RESP.hdr.status` = `DSM_ST_BAD_STATE`, `DSM_ST_BUSY` o `DSM_ST_NO_SPACE`. |
| `MSG_QUERY_RESP` | `0x41` | `src_slot`, `dst_slot`, `req_id`, `status`, `payload_len` (`>= 8 B`) | **Uso**: respuesta de diagnóstico con los registros solicitados.<br>**Salida**: `query_resp_t` (`8 B`: `kind[1]`, `more[1]`, `reserved[2]`, `count[4]`) seguido de `count * node_rec_t` (`52 B`), `stats_wire_t` (`96 B`), `count * page_rec_t` (`24 B`), texto de directorio (`DSM_QUERY_DIR`), `count * alloc_rec_t` (`24 B`) o `0 B` adicionales (`DSM_QUERY_HTML`).<br>**Errores**: `hdr.status` = `DSM_ST_OK`, `DSM_ST_BAD_STATE`, `DSM_ST_BUSY` o `DSM_ST_NO_SPACE`. |

#### Ejecución distribuida (`0x50`–`0x51`)

| Mensaje | Código | Cabecera y carga útil | Uso, entrada/salida y errores / NACK |
|---|---:|---|---|
| `MSG_DIST_RUN` | `0x50` | `src_slot`, `dst_slot`, `req_id`, `page_id=part_id`, `epoch`, `payload_len=48` (`dist_run_wire_t`) | **Uso**: orden del coordinador de trabajo (`dsm_dist_launch`) para ejecutar un `kernel_id` local sobre una partición.<br>**Entrada**: `48 B` (`job[4]`, `kernel[4]`, `part_id[4]`, `nparts[4]`, `deadline_ms[4]`, `src_va[8]`, `dst_va[8]`, `nbytes[8]`, `launch_seq[4]`).<br>**Salida**: ejecuta el kernel y responde `MSG_DIST_DONE`.<br>**Errores**: sin `MSG_NACK`; si el kernel no existe o los rangos salen de la vista responde `MSG_DIST_DONE` con `status=(uint32_t)DSM_ERR_INVALID` y `crc=0`. |
| `MSG_DIST_DONE` | `0x51` | `src_slot=worker`, `dst_slot=coord`, `req_id`, `page_id=part_id`, `epoch`, `payload_len=44` (`dist_done_wire_t`) | **Uso**: resultado de ejecución de una partición.<br>**Salida**: `44 B` (`job[4]`, `part_id[4]`, `status[4]`, `items[4]`, `crc[8]`, `us[8]`, `launch_seq[4]`, `faults_r[4]`, `faults_w[4]`).<br>**Errores**: el código de fallo del kernel viaja en `dist_done_wire_t.status` (`!= 0`, aportando `crc=0`). |

#### Asignador global de espacio (`0x60`–`0x65`)

| Mensaje | Código | Cabecera y carga útil | Uso, entrada/salida y errores / NACK |
|---|---:|---|---|
| `MSG_ALLOC_REQ` | `0x60` | `src_slot`, `dst_slot=coord`, `req_id`, `epoch`, `payload_len=16` (`alloc_msg_t`) | **Uso**: solicitud al coordinador vigente para reservar `npages` contiguas en la vista global.<br>**Entrada**: `16 B` (`npages[4]`, `first_page[4]=DSM_PAGE_ID_NONE`, `status[4]=DSM_ST_OK`, `pid[4]`).<br>**Salida**: `MSG_ALLOC_RESP` y difusión del mapa por `MSG_WELCOME`.<br>**Errores**: el rechazo viaja en `alloc_msg_t.status` de `MSG_ALLOC_RESP` (`DSM_ST_NOT_HOME`, `DSM_ST_BUSY`, `DSM_ST_NO_SPACE`, `DSM_ST_BAD_STATE`). |
| `MSG_ALLOC_RESP` | `0x61` | `src_slot=coord`, `dst_slot`, `req_id`, `epoch`, `status=DSM_ST_OK`, `payload_len=16` (`alloc_msg_t`) | **Uso**: respuesta con la página inicial concedida o el estado del mapa global.<br>**Salida**: `16 B` (`npages`, `first_page`, `status`, `pid`). Si `status == DSM_ST_NOT_HOME`, `first_page` indica la ranura del coordinador vigente.<br>**Errores**: `alloc_msg_t.status` = `DSM_ST_OK`, `DSM_ST_NO_SPACE`, `DSM_ST_NOT_HOME` (`DSM_ERR_AGAIN`), `DSM_ST_BUSY` (`DSM_ERR_BUSY`) o `DSM_ST_BAD_STATE` (`DSM_ERR_PROTO`). |
| `MSG_FREE_REQ` | `0x62` | `src_slot`, `dst_slot=coord`, `req_id`, `epoch`, `payload_len=16` (`alloc_msg_t`) | **Uso**: devolución de un rango reservado al mapa global del coordinador.<br>**Entrada**: `16 B` (`npages`, `first_page`, `status=DSM_ST_OK`, `pid`).<br>**Salida**: inserta y fusiona el hueco (idempotente ante reintentos), difunde `MSG_WELCOME` y responde `MSG_FREE_RESP`.<br>**Errores**: `alloc_msg_t.status` en `MSG_FREE_RESP`: `DSM_ST_NOT_HOME`, `DSM_ST_BUSY`, `DSM_ST_BAD_STATE`, `DSM_ST_NO_SPACE`. |
| `MSG_FREE_RESP` | `0x63` | `src_slot=coord`, `dst_slot`, `req_id`, `epoch`, `status=DSM_ST_OK`, `payload_len=16` (`alloc_msg_t`) | **Uso**: confirmación o rechazo de devolución de rango.<br>**Salida**: `16 B` (`npages`, `first_page`, `status`, `pid`).<br>**Errores**: `alloc_msg_t.status` = `DSM_ST_OK`, `DSM_ST_NO_SPACE`, `DSM_ST_NOT_HOME` (`DSM_ERR_AGAIN`), `DSM_ST_BUSY` o `DSM_ST_BAD_STATE`. |
| `MSG_ALLOC_SYNC` | `0x64` | `src_slot`, `dst_slot`, `epoch`, `payload_len=0` | **Uso**: sondeo del mapa global a los pares vivos cuando un nodo asume la coordinación tras una baja.<br>**Entrada**: el emisor envía `0 B` (en `wire_payload_ok()` cae bajo la regla por defecto `len <= DSM_MAX_PAYLOAD`).<br>**Salida**: cada par responde con `MSG_ALLOC_STATE`.<br>**Errores**: si falta alguna respuesta tras `500 ms`, `dsm_alloc`/`dsm_free` devuelven `DSM_ERR_BUSY`. |
| `MSG_ALLOC_STATE` | `0x65` | `src_slot`, `dst_slot`, `req_id`, `epoch`, `payload_len` (`welcome_t` empaquetado) | **Uso**: respuesta a `MSG_ALLOC_SYNC` con las marcas de agua y reservas conocidas por el par.<br>**Salida**: `welcome_t` serializado con registros `DSM_ALLOC_REC_WATERMARK` (en `wire_payload_ok()` cae bajo la regla por defecto `len <= DSM_MAX_PAYLOAD`).<br>**Errores**: tramas vacías o malformadas se ignoran. |

#### Rechazo genérico (`0x7F`)

| Mensaje | Código | Cabecera y carga útil | Uso, entrada/salida y errores / NACK |
|---|---:|---|---|
| `MSG_NACK` | `0x7F` | `src_slot`, `dst_slot`, `req_id`, `page_id` (en MSI), `status` (`dsm_status_code_t`), `payload_len=0` | **Uso**: rechazo explícito ante solicitudes MSI, `JOIN`, `LOCK_REQ` o `BARRIER_ARRIVE`.<br>**Salida**: `0 B` (`wire_payload_ok` exige `0`).<br>**Errores**: transporta en `hdr.status` cualquiera de los códigos `dsm_status_code_t` (`DSM_ST_NOT_HOME`, `DSM_ST_BAD_STATE`, `DSM_ST_BUSY`, `DSM_ST_SLOT_TAKEN`, `DSM_ST_NO_SPACE`, `DSM_ST_NODE_DOWN`, `DSM_ST_INVALID`, `DSM_ST_STALE_EPOCH`, `DSM_ST_NOT_CLUSTER`, `DSM_ST_CONFIG_MISMATCH`). |

### `dsm_stats_t`
| Campo | Tipo | Significado |
|---|---|---|
| `read_faults` | `uint64_t` | Fallos de página de lectura atendidos por SIGSEGV. |
| `write_faults` | `uint64_t` | Fallos de página de escritura atendidos por SIGSEGV. |
| `msgs_sent` | `uint64_t` | Mensajes enviados a otros nodos. |
| `msgs_recv` | `uint64_t` | Mensajes recibidos de otros nodos. |
| `bytes_sent` | `uint64_t` | Bytes enviados, incluida cabecera y payload. |
| `bytes_recv` | `uint64_t` | Bytes recibidos, incluida cabecera y payload. |
| `invalidations` | `uint64_t` | Invalidaciones aplicadas sobre copias locales, por orden remota o del home local. |
| `fault_latency_us_total` | `uint64_t` | Suma acumulada de latencia de resolución de fallos, en microsegundos. |
| `faults_serviced` | `uint64_t` | Fallos de página atendidos por el despachador, incluidos los que terminan en error. |
| `fault_latency_us_avg` | `uint64_t` | Latencia media por fallo resuelto, en microsegundos. |
| `pages_m` | `uint64_t` | Páginas locales en estado Modified. |
| `pages_s` | `uint64_t` | Páginas locales en estado Shared. |
| `pages_i` | `uint64_t` | Páginas locales en estado Invalid. |
| `tseq_discarded` | `uint64_t` | Respuestas descartadas por un número de secuencia de transacción repetido o antiguo. |
| `parity_deltas` | `uint64_t` | Deltas de paridad enviados a los pares del cluster. |
| `parity_bytes` | `uint64_t` | Bytes de paridad transmitidos a los pares del cluster. |
| `stripe_rebuilds` | `uint64_t` | Franjas de paridad reconstruidas a partir de los datos supervivientes. |
| `parity_latency_us` | `uint64_t` | Suma acumulada de la latencia de paridad, en microsegundos. |
| `dist_tasks_run` | `uint64_t` | Particiones de ejecución distribuida ejecutadas correctamente. |
| `dist_tasks_failed` | `uint64_t` | Particiones de ejecución distribuida que terminaron en fallo. |
| `hb_missed` | `uint64_t` | Transiciones a SUSPECT y DEAD acumuladas de los pares del clúster; cada episodio suma una vez por transición y no por intervalo. |
| `pending_count` | `uint32_t` | Operaciones de página pendientes de respuesta. |
| `wait_pool_used` | `uint32_t` | Entradas ocupadas del conjunto de espera. |
| `slots_enqueued` | `uint32_t` | Fallos encolados para el despachador. |
| `slots_woken` | `uint32_t` | Fallos resueltos y despertados por el despachador. |

### Constantes
| Constante | Valor | Significado |
|---|---|---|
| `MAX_NODES` | 256 | Ranuras máximas de membresía. |
| `DSM_SLOT_NONE` | `0xFFFFFFFF` | Sin ranura asignada. |
| `DSM_PAGE_ID_NONE` | `0xFFFFFFFF` | Sin página válida. |
| `DSM_TXN_NONE` | `0xFFFFFFFF` | Sin transacción asociada. |
| `DSM_WAIT_NONE` | `0xFFFFFFFF` | Sin entrada en cola de espera. |
| `DSM_MAX_PAYLOAD` | 1 MiB | Payload máximo de un mensaje. |
| `DSM_FAULTQ_CAP` | 4096 | Capacidad de la cola interna de fallos. |

## Aplicación de ejemplo: multiplicación de matrices

`apps/matmul.c` es una aplicación completa que usa el API como cualquier otro
programa: reserva A, B y C con `dsm_alloc`, llena A y B con un patrón determinista,
lanza H hilos que calculan filas de C, llama a `dsm_sync` y verifica el resultado contra
una referencia secuencial en memoria local. Todo el acceso a las matrices se hace con los
punteros de la vista; la referencia usa `malloc`.

La aplicación se ejecuta como cliente, así que necesita al menos un nodo en marcha:

```sh
make release
DSM_NODE_TAG=n1 ./build/bin/release/dsm dsm.conf   # terminal 1

./build/bin/release/matmul 256 --conf dsm.conf --hilos 4
./build/bin/release/matmul 64 --hilos 8
```

Argumentos: `[N] [--conf <archivo>] [--hilos H]`. `N` es el lado de las matrices
cuadradas (256 por defecto, máximo 2048) y `H` el número de hilos (4 por defecto). Sin
`--conf` se usa la carga por defecto de `dsm_init(NULL, 0)`, que lee `dsm.conf`. La salida
incluye dimensiones, hilos, tiempo de cálculo, tiempo de `dsm_sync`, checksum,
diferencia máxima y `VERIFICACION: OK` o `VERIFICACION: FALLO`.

## Ejemplo de uso

```c
#include "dsm.h"
#include <stdio.h>

int main(void)
{
    if (dsm_init(NULL, 0) != DSM_OK) {
        fprintf(stderr, "dsm_init: %s\n", dsm_strerror(DSM_ERR_CONFIG));
        return 1;
    }
    if (dsm_thread_attach() != DSM_OK) {
        dsm_finalize();
        return 1;
    }

    void *buf = NULL;
    dsm_status_t st = dsm_alloc(4096, &buf);
    if (st != DSM_OK) {
        fprintf(stderr, "dsm_alloc: %s\n", dsm_strerror(st));
    } else {
        ((int *)buf)[0] = 42;   /* el fallo de página lo resuelve el sistema */
    }

    uint32_t self = 0, nodes = 0;
    uint64_t total = 0;
    dsm_stats_t stats;
    dsm_node_id(&self);
    dsm_node_count(&nodes);
    dsm_global_size(&total);
    dsm_stats(&stats);
    printf("nodo %u de %u, %llu bytes, %llu fallos de lectura\n",
           self, nodes, (unsigned long long)total,
           (unsigned long long)stats.read_faults);

    dsm_thread_detach();
    dsm_finalize();
    return 0;
}
```
