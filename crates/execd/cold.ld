/*
 * execd's resident memory is mostly the code around what runs: a touched page brings its 64 KiB neighbourhood in
 * (the kernel's fault-around). Code linked between the functions a busy sandbox runs is paid for whether it is
 * called or not, so the code only `/v1/logs/fields` and `/v1/logs/aggregations` call goes in its own section,
 * after the rest. A name no longer matched costs memory, not behaviour: the `execd memory` check measures it.
 */
SECTIONS
{
  .text.cold_counts : ALIGN(64K)
  {
    /* A mangled name starts with `_`: `.text.hot.*` and `.text.startup.*`, which a profile-guided build orders
       itself, are left where it put them. */
    *(.text._*insight* .text.unlikely._*insight*
      .text._*logs_query3agg* .text.unlikely._*logs_query3agg*
      .text._*logs_query..agg* .text.unlikely._*logs_query..agg*
      .text._*logs_query6fields* .text.unlikely._*logs_query6fields*
      .text._*logs_query..fields* .text.unlikely._*logs_query..fields*
      .text._*sketches_ddsketch* .text.unlikely._*sketches_ddsketch*)
  }
}
INSERT AFTER .text;
