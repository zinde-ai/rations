/* Override the weak default in the prefixed jemalloc linked by tikv-jemallocator.
 * The allocator reads this at startup, before the server creates any threads.
 * A thread caches allocations of up to 4 KiB, at most 16 of each size.
 */
const char *_rjem_malloc_conf = "tcache_max:4096,tcache_ncached_max:8-4096:16";
