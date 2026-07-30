#include "global.h"
#include "phcc_selector.h"
#include "markov_predictor.h"
#include "mem_alloc.h"
#include "msg_queue.h"
#include "ycsb_query.h"
#include "tpcc_helper.h"
#include "tpcc.h"
#include "tpcc_query.h"

#if CC_ALG == PHCC

// ================================================================
// Init / Destroy
// ================================================================
void PHCCSelector::init() {
  pstats = new uint64_t[g_total_shard_num];
  is_high_conflict = new bool[g_total_shard_num];
  active_shard_refs = new uint16_t[g_total_shard_num];
  memset(pstats, 0, g_total_shard_num * sizeof(uint64_t));
  memset(is_high_conflict, false, g_total_shard_num * sizeof(bool));
  memset(active_shard_refs, 0, g_total_shard_num * sizeof(uint16_t));

  pthread_mutex_init(&active_mutex, NULL);

  total_predictions = 0;
  calvin_decisions  = 0;
  silo_decisions    = 0;
  declared_count    = 0;
  declared_silo_count = 0;
  skipped_bypass    = 0;
  declared_shortcut_cnt = 0;
  pm2_rollback_cnt  = 0;
  pm2_eval_cnt      = 0;
  pm2_continue_cnt  = 0;
  pm2_cumulative_risk = 0.0;
  pm2_rollback_time_ns = 0;
  pm1_prediction_cnt = 0;
  pm1_prediction_time_ns = 0;
}

PHCCSelector::~PHCCSelector() {
  delete[] pstats;
  delete[] is_high_conflict;
  delete[] active_shard_refs;
  pthread_mutex_destroy(&active_mutex);
}

// ================================================================
// Core dispatch
// ================================================================
int PHCCSelector::get_best_cc(Message* msg) {

  // Step 1: Declared transactions — full keyset known (prediction accuracy = 1.0)
  //   Extract complete read/write keys directly from message.
  //   Shard-level fast-path: if no active txn touches any accessed shard → Silo.
  //   Otherwise → precise key-level conflict check.
  if (msg->is_declared) {
    ATOM_ADD(declared_count, 1);

    std::unordered_set<uint64_t> read_set, write_set;
    extract_all_keys(msg, read_set, write_set);

    // Fast-path: shard-level check using active_shard_refs (O(K), lock-free)
    bool shard_busy = false;
    for (auto& key : read_set)
      if (__atomic_load_n(&active_shard_refs[key_to_shard(key)], __ATOMIC_RELAXED) > 0)
        { shard_busy = true; break; }
    if (!shard_busy) {
      for (auto& key : write_set)
        if (__atomic_load_n(&active_shard_refs[key_to_shard(key)], __ATOMIC_RELAXED) > 0)
          { shard_busy = true; break; }
    }

    if (!shard_busy) {
      ATOM_ADD(declared_shortcut_cnt, 1);
      ATOM_ADD(declared_silo_count, 1);
      ATOM_ADD(silo_decisions, 1);
      return SILO;
    }

    // Fallback: precise key-level conflict check against active txns
    std::vector<ActiveTxnInfo> snapshot;
    snapshot_active_txns(snapshot);
    bool conflict = false;
    for (auto& info : snapshot) {
      for (auto& key : read_set) {
        if (info.write_keys.count(key)) { conflict = true; break; }
      }
      if (!conflict) {
        for (auto& key : write_set) {
          if (info.read_keys.count(key) || info.write_keys.count(key)) { conflict = true; break; }
        }
      }
      if (conflict) break;
    }

    if (!conflict) {
      ATOM_ADD(declared_silo_count, 1);
      ATOM_ADD(silo_decisions, 1);
      return SILO;
    }
    return CALVIN;
  }

  ATOM_ADD(total_predictions, 1);

  // ============================================================
  // PM=1: Pre-read first K keys → predict → decide
  // ============================================================
  if (g_phcc_prediction_mode == 1) {

    uint64_t pred_start = get_sys_clock();

    // Optimization: quick active count check. If few active txns,
    // skip expensive prediction and default to SILO.
    {
      pthread_mutex_lock(&active_mutex);
      uint64_t active_count = active_txns.size();
      pthread_mutex_unlock(&active_mutex);
      if (active_count < PHCC_MIN_ACTIVE_FOR_PREDICT) {
        ATOM_ADD(silo_decisions, 1);
        ATOM_ADD(skipped_bypass, 1);
        add_pm1_prediction_time(get_sys_clock() - pred_start);
        return SILO;
      }
    }

    // Snapshot active txns once (lock held briefly)
    std::vector<ActiveTxnInfo> snapshot;
    snapshot_active_txns(snapshot);

    // Extract first K keys
    std::unordered_set<uint64_t> read_set, write_set;
    extract_first_k_keys(msg, g_phcc_prediction_k, read_set, write_set);

    // Predict remaining keys
    std::unordered_set<uint64_t> full_read = read_set;
    std::unordered_set<uint64_t> full_write = write_set;
    predict_remaining_keys(read_set, write_set, msg, full_read, full_write);

    // Shard-level fast-path: if none of the predicted shards have active txns,
    // skip expensive per-key conflict check and route to Silo.
    bool pred_shard_conflict = false;
    for (auto& key : full_read) {
      uint64_t s = key_to_shard(key);
      if (__atomic_load_n(&active_shard_refs[s], __ATOMIC_RELAXED) > 0)
        { pred_shard_conflict = true; break; }
    }
    if (!pred_shard_conflict) {
      for (auto& key : full_write) {
        uint64_t s = key_to_shard(key);
        if (__atomic_load_n(&active_shard_refs[s], __ATOMIC_RELAXED) > 0)
          { pred_shard_conflict = true; break; }
      }
    }

    if (!pred_shard_conflict) {
      ATOM_ADD(silo_decisions, 1);
      add_pm1_prediction_time(get_sys_clock() - pred_start);
      return SILO;
    }

    // Conflict check against snapshot (lock-free)
    uint64_t conflict_count = 0;
    for (auto& info : snapshot) {
      for (auto& key : full_read) {
        if (info.write_keys.count(key)) { conflict_count++; break; }
      }
      for (auto& key : full_write) {
        if (info.read_keys.count(key) || info.write_keys.count(key)) { conflict_count++; break; }
      }
    }

    double risk = snapshot.empty() ? 0.0 :
        (double)conflict_count / (double)snapshot.size();

    add_pm1_prediction_time(get_sys_clock() - pred_start);

    // MPR-aware threshold: at higher MPR, conflict probability is naturally
    // higher; scale threshold proportionally to maintain prediction quality.
    double thresh = g_phcc_prediction_threshold;
    if (g_mpr > 0.3) {
      thresh += (g_mpr - 0.3) * 0.15;  // mild increase at high MPR
      if (thresh > 0.60) thresh = 0.60;
    }

    if (risk > thresh) {
      ATOM_ADD(calvin_decisions, 1);
      return CALVIN;
    } else {
      ATOM_ADD(silo_decisions, 1);
      return SILO;
    }
  }

  // ============================================================
  // PM=2: Default SILO, re-evaluate later
  // ============================================================
  else {
    ATOM_ADD(silo_decisions, 1);
    return SILO;
  }
}

// ================================================================
// PM=2 post-K-steps re-evaluation
// ================================================================
bool PHCCSelector::predict_post_k_steps(TxnManager* txn, uint64_t cur_step) {
  if (g_phcc_prediction_mode != 2) return false;
  if (cur_step != g_phcc_prediction_k) return false;
  if (txn->algo != SILO) return false;

  ATOM_ADD(pm2_eval_cnt, 1);

  // Build accumulated read/write set from first K accesses
  std::unordered_set<uint64_t> acc_read, acc_write;
  for (uint64_t i = 0; i < cur_step && i < txn->txn->row_cnt; i++) {
    Access* access = txn->txn->accesses[i];
    uint64_t key = access->orig_row->get_primary_key();
    if (access->type == RD) acc_read.insert(key);
    else if (access->type == WR) acc_write.insert(key);
  }

  // Predict remaining keys
  std::unordered_set<uint64_t> full_read = acc_read, full_write = acc_write;
  predict_remaining_keys(acc_read, acc_write, nullptr, full_read, full_write);

  double risk = predict_conflict_level(full_read, full_write);
  pm2_cumulative_risk += risk;

  if (risk > 0.7) {
    ATOM_ADD(pm2_rollback_cnt, 1);
    return true;
  } else {
    ATOM_ADD(pm2_continue_cnt, 1);
    return false;
  }
}

// ================================================================
// Snapshot active transactions (lock held briefly)
// ================================================================
void PHCCSelector::snapshot_active_txns(std::vector<ActiveTxnInfo>& snapshot) {
  pthread_mutex_lock(&active_mutex);
  snapshot.reserve(active_txns.size());
  for (auto& kv : active_txns) {
    snapshot.push_back(kv.second);
  }
  pthread_mutex_unlock(&active_mutex);
}

// ================================================================
// Extract first K keys
// ================================================================
void PHCCSelector::extract_first_k_keys(Message* msg, uint64_t k,
                                         std::unordered_set<uint64_t>& read_set,
                                         std::unordered_set<uint64_t>& write_set) {
#if WORKLOAD == YCSB
  YCSBClientQueryMessage* cl_msg = (YCSBClientQueryMessage*)msg;
  auto& reqs = cl_msg->requests;
  uint64_t limit = (k < reqs.size()) ? k : reqs.size();
  for (uint64_t i = 0; i < limit; i++) {
    if (reqs[i]->acctype == RD) read_set.insert(reqs[i]->key);
    else if (reqs[i]->acctype == WR) write_set.insert(reqs[i]->key);
  }
#elif WORKLOAD == TPCC
  TPCCClientQueryMessage* tpcc_msg = (TPCCClientQueryMessage*)msg;
  uint64_t count = 0;
  switch (tpcc_msg->txn_type) {
    case TPCC_PAYMENT:
      if (count++ < k) { uint64_t key = tpcc_msg->w_id + TPCCTableKey::WAREHOUSE_OFFSET; read_set.insert(key); write_set.insert(key); }
      if (count++ < k) { uint64_t key = distKey(tpcc_msg->d_id, tpcc_msg->d_w_id) + TPCCTableKey::DISTRICT_OFFSET; read_set.insert(key); write_set.insert(key); }
      if (count++ < k) { uint64_t key = custKey(tpcc_msg->c_id, tpcc_msg->c_d_id, tpcc_msg->c_w_id) + TPCCTableKey::CUST_BY_ID_OFFSET; read_set.insert(key); write_set.insert(key); }
      break;
    case TPCC_NEW_ORDER:
      if (count++ < k) { uint64_t key = tpcc_msg->w_id + TPCCTableKey::WAREHOUSE_OFFSET; read_set.insert(key); write_set.insert(key); }
      if (count++ < k) { uint64_t key = distKey(tpcc_msg->d_id, tpcc_msg->w_id) + TPCCTableKey::DISTRICT_OFFSET; read_set.insert(key); write_set.insert(key); }
      if (count++ < k) { uint64_t key = custKey(tpcc_msg->c_id, tpcc_msg->d_id, tpcc_msg->w_id) + TPCCTableKey::CUST_BY_ID_OFFSET; read_set.insert(key); write_set.insert(key); }
      for (uint64_t i = 0; count < k && i < tpcc_msg->ol_cnt; i++) {
        uint64_t key = tpcc_msg->items[i]->ol_i_id + TPCCTableKey::ITEM_OFFSET; read_set.insert(key); count++;
        if (count >= k) break;
        key = stockKey(tpcc_msg->items[i]->ol_i_id, tpcc_msg->items[i]->ol_supply_w_id) + TPCCTableKey::STOCK_OFFSET; read_set.insert(key); write_set.insert(key); count++;
      }
      break;
    default: break;
  }
#endif
}

// ================================================================
// Extract ALL keys
// ================================================================
void PHCCSelector::extract_all_keys(Message* msg,
                                     std::unordered_set<uint64_t>& read_set,
                                     std::unordered_set<uint64_t>& write_set) {
#if WORKLOAD == YCSB
  YCSBClientQueryMessage* cl_msg = (YCSBClientQueryMessage*)msg;
  for (uint64_t i = 0; i < cl_msg->requests.size(); i++) {
    if (cl_msg->requests[i]->acctype == RD) read_set.insert(cl_msg->requests[i]->key);
    else if (cl_msg->requests[i]->acctype == WR) write_set.insert(cl_msg->requests[i]->key);
  }
#elif WORKLOAD == TPCC
  TPCCClientQueryMessage* tpcc_msg = (TPCCClientQueryMessage*)msg;
  switch (tpcc_msg->txn_type) {
    case TPCC_PAYMENT: {
      uint64_t key;
      key = tpcc_msg->w_id + TPCCTableKey::WAREHOUSE_OFFSET; read_set.insert(key); write_set.insert(key);
      key = distKey(tpcc_msg->d_id, tpcc_msg->d_w_id) + TPCCTableKey::DISTRICT_OFFSET; read_set.insert(key); write_set.insert(key);
      key = custKey(tpcc_msg->c_id, tpcc_msg->c_d_id, tpcc_msg->c_w_id) + TPCCTableKey::CUST_BY_ID_OFFSET; read_set.insert(key); write_set.insert(key);
      break;
    }
    case TPCC_NEW_ORDER: {
      uint64_t key;
      key = tpcc_msg->w_id + TPCCTableKey::WAREHOUSE_OFFSET; read_set.insert(key); write_set.insert(key);
      key = distKey(tpcc_msg->d_id, tpcc_msg->w_id) + TPCCTableKey::DISTRICT_OFFSET; read_set.insert(key); write_set.insert(key);
      key = custKey(tpcc_msg->c_id, tpcc_msg->d_id, tpcc_msg->w_id) + TPCCTableKey::CUST_BY_ID_OFFSET; read_set.insert(key); write_set.insert(key);
      for (uint64_t i = 0; i < tpcc_msg->ol_cnt; i++) {
        key = tpcc_msg->items[i]->ol_i_id + TPCCTableKey::ITEM_OFFSET; read_set.insert(key);
        key = stockKey(tpcc_msg->items[i]->ol_i_id, tpcc_msg->items[i]->ol_supply_w_id) + TPCCTableKey::STOCK_OFFSET; read_set.insert(key); write_set.insert(key);
      }
      break;
    }
    default: break;
  }
#endif
}

// ================================================================
// Predict remaining keys based on first K (Markov chain or full extraction)
// ================================================================
void PHCCSelector::predict_remaining_keys(
    const std::unordered_set<uint64_t>& k_read,
    const std::unordered_set<uint64_t>& k_write,
    Message* msg,
    std::unordered_set<uint64_t>& full_read,
    std::unordered_set<uint64_t>& full_write) {

  if (g_phcc_markov_enable) {
    // --- Markov chain prediction ---
    // Convert read/write key sets to ordered shard array
    uint64_t first_k_shards[MARKOV_PREDICT_TOP * 2];
    uint64_t shard_count = 0;
    for (auto& key : k_read) {
      if (shard_count < MARKOV_PREDICT_TOP * 2)
        first_k_shards[shard_count++] = key_to_shard(key);
    }
    for (auto& key : k_write) {
      if (shard_count < MARKOV_PREDICT_TOP * 2)
        first_k_shards[shard_count++] = key_to_shard(key);
    }

    // Predict likely successor shards
    std::unordered_set<uint64_t> predicted_shards;
    markov_predictor.predict(first_k_shards, shard_count,
                             predicted_shards, MARKOV_PREDICT_TOP);

    // Generate synthetic keys in predicted shards (2 keys per shard as estimate)
    uint64_t base = g_node_id;  // unique per-node offset
    for (auto& shard : predicted_shards) {
      full_read.insert(shard * 10000 + base + 1);
      full_write.insert(shard * 10000 + base + 2);
    }

    // Also include the first K keys themselves (already known)
    for (auto& key : k_read)  full_read.insert(key);
    for (auto& key : k_write) full_write.insert(key);

    return;
  }

  // --- Original prediction (non-Markov) ---
  if (msg != nullptr) {
    // PM=1: full key set is available in the message
    extract_all_keys(msg, full_read, full_write);
    return;
  }

  // PM=2: conservative estimate based on shards seen so far
  std::unordered_set<uint64_t> all_shards;
  for (auto& key : k_read)  all_shards.insert(key_to_shard(key));
  for (auto& key : k_write) all_shards.insert(key_to_shard(key));
  for (auto& shard : all_shards) {
    full_read.insert(shard * 10000 + g_node_id);
    if (!k_write.empty()) full_write.insert(shard * 20000 + g_node_id);
  }
}

// ================================================================
// Conflict level prediction (optimized: uses snapshot, lock-free)
// ================================================================
double PHCCSelector::predict_conflict_level(
    const std::unordered_set<uint64_t>& read_set,
    const std::unordered_set<uint64_t>& write_set) {

  uint64_t conflict_count = conflict_keys(read_set, write_set);

  pthread_mutex_lock(&active_mutex);
  uint64_t active_count = active_txns.size();
  pthread_mutex_unlock(&active_mutex);

  if (active_count == 0) return 0.0;
  double risk = (double)conflict_count / (double)active_count;
  return risk > 1.0 ? 1.0 : risk;
}

// ================================================================
// Conflict key counting (optimized: break early per txn)
// ================================================================
uint64_t PHCCSelector::conflict_keys(const std::unordered_set<uint64_t>& read_set,
                                      const std::unordered_set<uint64_t>& write_set) {
  uint64_t count = 0;
  pthread_mutex_lock(&active_mutex);
  for (auto& kv : active_txns) {
    auto& info = kv.second;
    bool conflict = false;
    for (auto& key : read_set) {
      if (info.write_keys.count(key)) { conflict = true; break; }
    }
    if (!conflict) {
      for (auto& key : write_set) {
        if (info.read_keys.count(key) || info.write_keys.count(key)) { conflict = true; break; }
      }
    }
    if (conflict) count++;
  }
  pthread_mutex_unlock(&active_mutex);
  return count;
}

// ================================================================
// Update prediction statistics on abort
// ================================================================
#if WORKLOAD == YCSB
void PHCCSelector::update_prediction_stats(row_t* row) {
  uint64_t shard = key_to_shard(row->get_primary_key());
  ATOM_ADD(pstats[shard], 1);
}
#elif WORKLOAD == TPCC
void PHCCSelector::update_prediction_stats(TPCCQuery* query, row_t* row) {
  auto table_name = row->get_table_name();
  uint64_t key = row->get_primary_key();
  if      (!strcmp(table_name, "WAREHOUSE")) key += TPCCTableKey::WAREHOUSE_OFFSET;
  else if (!strcmp(table_name, "DISTRICT"))  key += TPCCTableKey::DISTRICT_OFFSET;
  else if (!strcmp(table_name, "ITEM"))      key += TPCCTableKey::ITEM_OFFSET;
  else if (!strcmp(table_name, "STOCK"))     key += TPCCTableKey::STOCK_OFFSET;
  else if (!strcmp(table_name, "CUSTOMER")) {
    if (query->txn_type == TPCC_PAYMENT && query->by_last_name) {
      key = custNPKey(query->c_last, query->c_d_id, query->c_w_id) + TPCCTableKey::CUST_BY_NAME_OFFSET;
    } else {
      key += TPCCTableKey::CUST_BY_ID_OFFSET;
    }
  } else return;
  ATOM_ADD(pstats[key_to_shard(key)], 1);
}
#endif

// ================================================================
// Record / Remove active transaction info
// ================================================================
void PHCCSelector::record_txn_info(TxnManager* txn) {
  ActiveTxnInfo info;
  info.txn_id = txn->get_txn_id();
  info.algo = txn->algo;
  info.start_time = get_sys_clock();
  uint64_t seen_shards[32];  // track unique shards touched (max 32 access rows)
  uint64_t unique_cnt = 0;
  for (uint64_t i = 0; i < txn->txn->row_cnt; i++) {
    Access* access = txn->txn->accesses[i];
    uint64_t key = access->orig_row->get_primary_key();
    if (access->type == RD) info.read_keys.insert(key);
    else if (access->type == WR) info.write_keys.insert(key);
    // Track unique shards for fast conflict lookup
    uint64_t shard = key_to_shard(key);
    bool dup = false;
    for (uint64_t j = 0; j < unique_cnt && j < 32; j++) {
      if (seen_shards[j] == shard) { dup = true; break; }
    }
    if (!dup && unique_cnt < 32) seen_shards[unique_cnt++] = shard;
  }
  pthread_mutex_lock(&active_mutex);
  active_txns[info.txn_id] = info;
  for (uint64_t j = 0; j < unique_cnt; j++)
    __atomic_fetch_add(&active_shard_refs[seen_shards[j]], 1, __ATOMIC_RELAXED);
  // Store shards in info for cleanup on remove
  active_txns[info.txn_id].shard_cnt = unique_cnt;
  for (uint64_t j = 0; j < unique_cnt && j < 16; j++)
    active_txns[info.txn_id].shards[j] = seen_shards[j];
  pthread_mutex_unlock(&active_mutex);
}

void PHCCSelector::remove_txn_info(TxnManager* txn) {
#if PHCC_MARKOV_ENABLE
  // Record Markov access pattern from txn's actual accesses
  if (g_phcc_markov_enable && txn->txn && txn->txn->row_cnt > 0) {
    uint64_t shards[MARKOV_PREDICT_TOP * 4];
    uint64_t shard_count = 0;
    for (uint64_t i = 0; i < txn->txn->row_cnt && shard_count < MARKOV_PREDICT_TOP * 4; i++) {
      shards[shard_count++] = key_to_shard(txn->txn->accesses[i]->orig_row->get_primary_key());
    }
    if (shard_count > 0) {
      markov_predictor.record(shards,
          (g_phcc_prediction_k < shard_count) ? g_phcc_prediction_k : shard_count,
          shards, shard_count);
    }
  }
#endif

  pthread_mutex_lock(&active_mutex);
  // Decrement per-shard active refs before erasing
  auto it = active_txns.find(txn->get_txn_id());
  if (it != active_txns.end()) {
    for (uint64_t j = 0; j < it->second.shard_cnt && j < 16; j++)
      __atomic_fetch_sub(&active_shard_refs[it->second.shards[j]], 1, __ATOMIC_RELAXED);
  }
  active_txns.erase(txn->get_txn_id());
  pthread_mutex_unlock(&active_mutex);
}

#endif  // CC_ALG == PHCC
