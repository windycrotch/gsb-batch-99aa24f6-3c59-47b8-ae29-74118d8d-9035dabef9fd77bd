# Shared-page acceptance report (20261210T070750Z UTC)

- Base URL: `http://127.0.0.1:18090`
- Stack: mysql=127.0.0.1:13316(native) redis=127.0.0.1:16380
- Topology: entries=200 concurrency=50 rounds=3
- Result: **16/16 scenarios passed**

| Scenario | Result | Detail |
| --- | --- | --- |
| `01_http_contract` | ✅ PASS | health=True canonical_n=200/200 no_placeholder=True readonly_perm=True db_match=True login_codes=40001,40001 stock_token=True (db_order_n=200 matches_http=True) |
| `02_duplicate_join_concurrent` | ✅ PASS | target=R1111vf calls=24 all_ok=True winners(new)=1 already=23 http_count=1 db_rows=1 gained=1 retry_codes=1,1 retry_already=True,True |
| `03_stale_sort_rejected` | ✅ PASS | stale_code=409 msg='space changed; refresh before sorting' refresh_hint=True fresh_preserved=True list_unchanged_by_rejected_sort=True db_audit=db order==http (202 entries), sort dense, no dups |
| `04_add_vs_checked_sort_race` | ✅ PASS | round5: sort_code=409 adds_ok=12/12 final_n=274 set_ok=True no_dup=True last_write_list_matches=True db=[db order==http (274 entries), sort dense, no dups]; totals sort_committed=2 sort_rejected_409=4 |
| `05_legacy_sort_preserves_adds` | ✅ PASS | round3: legacy_sort_code=1 adds=10/10 preserved=True no_dup=True final_n=314 db=[db order==http (314 entries), sort dense, no dups] |
| `06_remove_sort_add_race` | ✅ PASS | round2: sort=1 removes_ok=8/8 adds_ok=4/4 victims_gone=True fresh_kept=True no_dup=True last_write_match=True db=[db order==http (302 entries), sort monotonic, no dups] |
| `07_revoke_then_join_rejected_and_removable` | ✅ PASS | fixture E=E1113m9 O=O1113m9: join_perm=True revoke=1 placeholder=True rejoin_code=404 getPage_code=404 remove_cleanup=True; readonly_e2e=True (ro_rejoin=404) |
| `08_revoke_vs_join_race` | ✅ PASS | rounds=10 race_join_committed=0 race_join_rejected=10 post_revoke_probe_all_404=true chain_db_clean=True  |
| `09_latency_50x200_mixed` | ✅ PASS | n=150 success=106 SUCCESS p95=199.5ms(<=200) p99=201.7ms(<=500) max=203.6ms; ALL p95=199.5 p99=202.1 max=203.6ms(<=5000); codes={'1': 106, '409': 44} transport=0 5xx=0 |
| `10_sort_rebuild_50_concurrent_200` | ✅ PASS | all_ok=True bad_codes=[] n_ok=50/50 p50=150.4 p95=323.3 p99=343.3 max=346.9ms(ceiling 5000ms; budget gated in 09); db=[db order==http (200 entries), sort dense, no dups] |
| `11_getmyspace_50_concurrent_200` | ✅ PASS | n_ok=50/50 p50=32.1 p95=53.9 p99=57.7 max=58.7ms codes={'1': 50} (read endpoint not part of the write budget) |
| `12_deadlock_audit_before_outage` | ✅ PASS | no InnoDB deadlock reported since MySQL start |
| `13_db_outage_propagation_and_recovery` | ✅ PASS | outage[space_viewer:code=500 ms=11; space_chain:code=500 ms=10; add:code=-1 ms=6; sort:code=-1 ms=4; stock:code=500 ms=5] swallowed_placeholder=False health_during_outage=True slowest_outage_req=11ms; mysql_alive=True api_recovered=True recovery_join j1=1 j2=1/already=True fresh_db_rows=1 burst30_all_ok=True db=[db order==http (211 entries), sort dense, no dups] |
| `12_deadlock_audit_after_recovery` | ✅ PASS | no InnoDB deadlock reported since MySQL start |
| `14_final_consistency_audit` | ✅ PASS | viewer_n=211 no_dup=True viewer_db=[db order==http (211 entries), sort monotonic, no dups]; chain_n=0 chain_db=[db order==http (0 entries), sort monotonic, no dups] |
| `15_retry_idempotent` | ✅ PASS | add_idem=True(db_rows=1, already=5/5); save_converge=True(n=212); remove_idem=True(db_rows=0); db=[db order==http (211 entries), sort monotonic, no dups] |
