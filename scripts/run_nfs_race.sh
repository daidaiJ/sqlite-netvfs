#!/bin/bash
set -u
# Two-client NFS race test for the Docker lab in docs/nfs-lab.md.
# Override with env vars if your containers/paths differ.
LAB_ROOT="${LAB_ROOT:-$HOME/sqlite-verify}"
D1="docker exec ${NFS_CLIENT1:-nfs-client-1}"
D2="docker exec ${NFS_CLIENT2:-nfs-client-2}"
MNT="${NFS_MNT:-/mnt/nfs}"
S="${NFS_TOOLS:-/work/nfs-scripts}/nfs_race.py"
RES="${NFS_HOST_RESULTS:-$LAB_ROOT/results}"
mkdir -p "$RES"

run_rollback() {
  echo "== rollback two clients (DELETE+FULL) =="
  $D1 rm -rf $MNT/race/rb.db $MNT/race/rb.db-journal
  $D1 python3 $S init $MNT/race/rb.db DELETE FULL > "$RES/race_rb_init.json" 2>&1
  cat "$RES/race_rb_init.json"
  ( $D1 timeout 90 python3 $S writer $MNT/race/rb.db DELETE FULL 0 1 200 A 8000 0 > "$RES/race_rb_A.json" 2>&1 ) &
  P1=$!
  ( $D2 timeout 90 python3 $S writer $MNT/race/rb.db DELETE FULL 0 1000 1199 B 8000 0 > "$RES/race_rb_B.json" 2>&1 ) &
  P2=$!
  wait $P1; wait $P2
  cat "$RES/race_rb_A.json"; cat "$RES/race_rb_B.json"
  $D1 python3 $S check $MNT/race/rb.db rollback_two_clients > "$RES/race_rb_check.json" 2>&1
  cat "$RES/race_rb_check.json"
}

run_wal() {
  echo "== WAL two clients (WAL+NORMAL) =="
  $D1 rm -rf $MNT/race/wal.db $MNT/race/wal.db-shm $MNT/race/wal.db-wal
  $D1 python3 $S init $MNT/race/wal.db WAL NORMAL > "$RES/race_wal_init.json" 2>&1
  cat "$RES/race_wal_init.json"
  ( $D1 timeout 60 python3 $S writer $MNT/race/wal.db WAL NORMAL 0 1 150 A 3000 0 > "$RES/race_wal_A.json" 2>&1 ) &
  P1=$!
  ( $D2 timeout 60 python3 $S writer $MNT/race/wal.db WAL NORMAL 0 1000 1149 B 3000 0 > "$RES/race_wal_B.json" 2>&1 ) &
  P2=$!
  wait $P1; wait $P2
  cat "$RES/race_wal_A.json"; cat "$RES/race_wal_B.json"
  $D1 python3 $S check $MNT/race/wal.db wal_two_clients > "$RES/race_wal_check.json" 2>&1
  cat "$RES/race_wal_check.json"
}

run_excl() {
  echo "== EXCLUSIVE guard (PERSIST+FULL) =="
  $D1 rm -rf $MNT/race/excl.db $MNT/race/excl.db-journal
  $D1 python3 $S init $MNT/race/excl.db PERSIST FULL > "$RES/race_excl_init.json" 2>&1
  cat "$RES/race_excl_init.json"
  ( $D1 timeout 30 python3 $S hold $MNT/race/excl.db PERSIST FULL 6 > /tmp/race_hold.out 2>&1 ) &
  HOLD=$!
  sleep 1.5
  $D2 timeout 30 python3 $S writer $MNT/race/excl.db PERSIST FULL 0 5000 5000 B 2000 0 > "$RES/race_excl_B.json" 2>&1
  cat "$RES/race_excl_B.json"
  wait $HOLD
  cat /tmp/race_hold.out
  $D1 python3 $S check $MNT/race/excl.db exclusive_guard > "$RES/race_excl_check.json" 2>&1
  cat "$RES/race_excl_check.json"
}

run_rollback
run_wal
run_excl
