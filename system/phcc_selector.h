#ifndef _PHCC_SELECTOR_H_
#define _PHCC_SELECTOR_H_

#include "global.h"
#include "message.h"
#include "helper.h"
#include "tpcc_helper.h"
#include "tpcc_query.h"

#include <unordered_set>
#include <vector>

#if CC_ALG == PHCC

/**
 * PHCCSelector - Predictive Hybrid CC Selector (optimized)
 *
 * Prediction modes:
 *   PM=1: Pre-read first K keys, predict remaining, decide before execution.
 *   PM=2: Default SILO for undeclared, re-evaluate after K steps.
 *
 * Optimizations:
 *   - unordered_set for O(1) key lookups (vs std::set O(log n))
 *   - Snapshot active_txns under lock, process outside (reduces contention)
 *   - Short-circuit when active_txns is below threshold (skip expensive prediction)
 *   - Direct Silo dispatch for single-partition with no active conflicts
 */

#if WORKLOAD == TPCC
#if !defined(_TPCCTABLEKEY_DEFINED_)
#define _TPCCTABLEKEY_DEFINED_
namespace TPCCTableKey {
const uint64_t WAREHOUSE_START = 1,
              WAREHOUSE_END = g_num_wh,
              DISTRICT_START = distKey(1, 1),
              DISTRICT_END = distKey(g_dist_per_wh, g_num_wh),
              CUST_BY_ID_START = custKey(1, 1, 1),
              CUST_BY_ID_END = custKey(g_cust_per_dist, g_dist_per_wh, g_num_wh),
              CUST_BY_NAME_START = custNPKey((char*)"BARBARBAR", 1, 1),
              CUST_BY_NAME_END = custNPKey((char*)"OUGHTOUGHTOUGHT", g_dist_per_wh, g_num_wh),
              STOCK_START = stockKey(1, 1),
              STOCK_END = stockKey(g_max_items, g_num_wh),
              ITEM_START = 1,
              ITEM_END = g_max_items;

const uint64_t WAREHOUSE_OFFSET = 0,
              DISTRICT_OFFSET = WAREHOUSE_END - WAREHOUSE_START + 1 + WAREHOUSE_OFFSET,
              ITEM_OFFSET = DISTRICT_END - DISTRICT_START + 1 + DISTRICT_OFFSET,
              STOCK_OFFSET = ITEM_END - ITEM_START + 1 + ITEM_OFFSET,
              CUST_BY_ID_OFFSET = STOCK_END - STOCK_START + 1 + STOCK_OFFSET,
              CUST_BY_NAME_OFFSET = CUST_BY_ID_END - CUST_BY_ID_START + 1 + CUST_BY_ID_OFFSET;
}
#endif  // _TPCCTABLEKEY_DEFINED_
#endif  // WORKLOAD == TPCC

// Minimum active transactions before performing conflict prediction.
// Below this, Silo is always chosen (prediction overhead > benefit).
#define PHCC_MIN_ACTIVE_FOR_PREDICT 4

class PHCCSelector {
 public:
  void init();
  ~PHCCSelector();

  int  get_best_cc(Message* msg);
  bool predict_post_k_steps(TxnManager* txn, uint64_t cur_step);

  void record_txn_info(TxnManager* txn);
  void remove_txn_info(TxnManager* txn);

#if WORKLOAD == YCSB
  void update_prediction_stats(row_t* row);
#elif WORKLOAD == TPCC
  void update_prediction_stats(TPCCQuery* query, row_t* row);
#endif

  // Statistics
  uint64_t get_total_predictions() { return total_predictions; }
  uint64_t get_calvin_decisions()  { return calvin_decisions; }
  uint64_t get_silo_decisions()    { return silo_decisions; }
  uint64_t get_declared_count()    { return declared_count; }
  uint64_t get_declared_silo_count() { return declared_silo_count; }
  uint64_t get_skipped_bypass()    { return skipped_bypass; }

  uint64_t get_pm2_eval_cnt()      { return pm2_eval_cnt; }
  uint64_t get_pm2_rollback_cnt()  { return pm2_rollback_cnt; }
  uint64_t get_pm2_continue_cnt()  { return pm2_continue_cnt; }
  double   get_pm2_avg_risk()      { return pm2_eval_cnt ? pm2_cumulative_risk / pm2_eval_cnt : 0.0; }
  double   get_pm2_rollback_time_ms() { return pm2_rollback_time_ns / 1000000.0; }
  double   get_pm2_avg_rollback_us()  { return pm2_rollback_cnt ? (pm2_rollback_time_ns / 1000.0) / pm2_rollback_cnt : 0.0; }
  void     add_pm2_rollback_time(uint64_t ns) { pm2_rollback_time_ns += ns; }

  uint64_t get_pm1_prediction_cnt()    { return pm1_prediction_cnt; }
  double   get_pm1_prediction_time_ms(){ return pm1_prediction_time_ns / 1000000.0; }
  double   get_pm1_avg_prediction_us() { return pm1_prediction_cnt ? (pm1_prediction_time_ns / 1000.0) / pm1_prediction_cnt : 0.0; }
  void     add_pm1_prediction_time(uint64_t ns) { pm1_prediction_time_ns += ns; pm1_prediction_cnt++; }

 private:
  struct ActiveTxnInfo {
    uint64_t txn_id;
    std::unordered_set<uint64_t> read_keys;
    std::unordered_set<uint64_t> write_keys;
    int algo;
    uint64_t start_time;
    uint64_t shards[16];       // unique shards touched (for refcount cleanup)
    uint64_t shard_cnt;
  };

  void extract_first_k_keys(Message* msg, uint64_t k,
                            std::unordered_set<uint64_t>& read_set,
                            std::unordered_set<uint64_t>& write_set);
  void extract_all_keys(Message* msg,
                        std::unordered_set<uint64_t>& read_set,
                        std::unordered_set<uint64_t>& write_set);
  void predict_remaining_keys(const std::unordered_set<uint64_t>& k_read,
                              const std::unordered_set<uint64_t>& k_write,
                              Message* msg,
                              std::unordered_set<uint64_t>& full_read,
                              std::unordered_set<uint64_t>& full_write);

  double predict_conflict_level(const std::unordered_set<uint64_t>& read_set,
                                const std::unordered_set<uint64_t>& write_set);

  uint64_t conflict_keys(const std::unordered_set<uint64_t>& read_set,
                         const std::unordered_set<uint64_t>& write_set);

  // Get a snapshot of active txns (holds lock briefly, returns copy)
  void snapshot_active_txns(std::vector<ActiveTxnInfo>& snapshot);

  std::map<uint64_t, ActiveTxnInfo> active_txns;
  pthread_mutex_t active_mutex;

  uint64_t* pstats;
  bool* is_high_conflict;
  uint16_t* active_shard_refs;   // per-shard active transaction count (fast conflict check)
  uint64_t declared_shortcut_cnt; // declared txns that short-circuited via shard check

  uint64_t total_predictions;
  uint64_t calvin_decisions;
  uint64_t silo_decisions;
  uint64_t declared_count;
  uint64_t declared_silo_count; // declared txns routed to Silo (conflict-free)
  uint64_t skipped_bypass;     // transactions that skipped prediction (low active count)

  uint64_t pm2_eval_cnt;
  uint64_t pm2_rollback_cnt;
  uint64_t pm2_continue_cnt;
  double   pm2_cumulative_risk;
  uint64_t pm2_rollback_time_ns;

  uint64_t pm1_prediction_cnt;
  uint64_t pm1_prediction_time_ns;
};

extern PHCCSelector phcc_selector;

#endif  // CC_ALG == PHCC
#endif  // _PHCC_SELECTOR_H_
