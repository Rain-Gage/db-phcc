#include "global.h"
#include "markov_predictor.h"
#include "mem_alloc.h"
#include "helper.h"

#if CC_ALG == PHCC

static inline uint64_t fnv64a(const uint64_t* data, uint64_t len) {
  uint64_t h = 14695981039346656037ULL;
  for (uint64_t i = 0; i < len; i++) { h ^= data[i]; h *= 1099511628211ULL; }
  return h;
}

// ================================================================
// Init / Destroy
// ================================================================
void MarkovPredictor::init() {
  table = (MarkovEntry*) mem_allocator.align_alloc(
      sizeof(MarkovEntry) * MARKOV_TABLE_SIZE);
  memset(table, 0, sizeof(MarkovEntry) * MARKOV_TABLE_SIZE);
  table_mask = MARKOV_TABLE_SIZE - 1;
  total_observations = 0;
  eviction_counter = 0;
  entry_count = 0;

  // Batch buffer
  batch_capacity = MARKOV_BATCH_SIZE;
  batch_mask = MARKOV_BATCH_SIZE - 1;
  batch_buffer = (MarkovBatchRecord*) mem_allocator.align_alloc(
      sizeof(MarkovBatchRecord) * MARKOV_BATCH_SIZE);
  memset(batch_buffer, 0, sizeof(MarkovBatchRecord) * MARKOV_BATCH_SIZE);
  batch_head = 0;
  batch_tail = 0;
  flush_lock = 0;
}

MarkovPredictor::~MarkovPredictor() {
  flush();  // final flush
  mem_allocator.free(table, sizeof(MarkovEntry) * MARKOV_TABLE_SIZE);
  mem_allocator.free(batch_buffer, sizeof(MarkovBatchRecord) * MARKOV_BATCH_SIZE);
}

// ================================================================
// Spin-lock helpers
// ================================================================
bool MarkovPredictor::try_acquire_flush() {
  uint32_t retries = 0;
  while (!__sync_bool_compare_and_swap(&flush_lock, 0, 1)) {
    if (++retries >= MARKOV_FLUSH_RETRIES) return false;
    PAUSE_SILO;
  }
  return true;
}
void MarkovPredictor::release_flush() { flush_lock = 0; }

// ================================================================
// Hash
// ================================================================
uint64_t MarkovPredictor::hash_state(const uint64_t* shards, uint64_t k) const {
  return fnv64a(shards, k);
}

// ================================================================
// Hash table: find_or_create (called only from flush path)
// ================================================================
MarkovEntry* MarkovPredictor::find_or_create(uint64_t state_hash) {
  uint64_t idx = state_hash & table_mask;
  for (uint64_t i = 0; i < MARKOV_TABLE_SIZE; i++) {
    MarkovEntry* e = &table[(idx + i) & table_mask];
    if (e->state_hash == state_hash) {
      e->last_access = __sync_fetch_and_add(&eviction_counter, 1);
      return e;
    }
    if (e->state_hash == 0) {
      if (__sync_bool_compare_and_swap(&e->state_hash, 0, state_hash)) {
        e->last_access = __sync_fetch_and_add(&eviction_counter, 1);
        __sync_fetch_and_add(&entry_count, 1);
        return e;
      }
      if (e->state_hash == state_hash) {
        e->last_access = __sync_fetch_and_add(&eviction_counter, 1);
        return e;
      }
      continue;
    }
  }
  evict_lru();
  return find_or_create(state_hash);
}

void MarkovPredictor::evict_lru() {
  uint64_t min_access = UINT64_MAX, min_idx = 0;
  for (uint64_t i = 0; i < MARKOV_TABLE_SIZE; i++) {
    if (table[i].state_hash && table[i].last_access < min_access) {
      min_access = table[i].last_access; min_idx = i;
    }
  }
  table[min_idx].state_hash = 0;
  memset(table[min_idx].next_shard_freq, 0, sizeof(table[min_idx].next_shard_freq));
  memset(table[min_idx].next_shard_id, 0, sizeof(table[min_idx].next_shard_id));
  table[min_idx].total_obs = 0;
  __sync_fetch_and_sub(&entry_count, 1);
}

// ================================================================
// Apply a single batch record to the hash table
// ================================================================
void MarkovPredictor::apply_record(const MarkovBatchRecord& rec) {
  MarkovEntry* e = find_or_create(rec.state_hash);
  for (uint64_t j = 0; j < MARKOV_PREDICT_TOP; j++) {
    if (e->next_shard_id[j] == rec.shard || e->next_shard_id[j] == 0) {
      if (__sync_bool_compare_and_swap(&e->next_shard_id[j], 0, rec.shard) ||
          e->next_shard_id[j] == rec.shard) {
        __sync_fetch_and_add(&e->next_shard_freq[j], 1);
        break;
      }
    }
  }
  __sync_fetch_and_add(&e->total_obs, 1);
}

// ================================================================
// Batch enqueue (producer side — called from any thread)
// ================================================================
void MarkovPredictor::record(const uint64_t* first_k_shards, uint64_t k,
                              const uint64_t* all_shards, uint64_t n) {
  if (k == 0 || n <= k) return;

  uint64_t state_hash = hash_state(first_k_shards, k);

  // Enqueue one batch record per successor shard
  for (uint64_t i = k; i < n && i < k + MARKOV_PREDICT_TOP; i++) {
    uint64_t shard = all_shards[i];
    uint64_t slot = __sync_fetch_and_add(&batch_head, 1) & batch_mask;
    MarkovBatchRecord& rec = batch_buffer[slot];
    rec.state_hash = state_hash;
    rec.shard = shard;
  }

  __sync_fetch_and_add(&total_observations, 1);

  // Trigger flush when buffer reaches threshold
  uint64_t pending = batch_head - batch_tail;
  if (pending >= MARKOV_BATCH_FLUSH) {
    flush();
  }
}

// ================================================================
// Flush pending records to hash table
// ================================================================
void MarkovPredictor::flush() {
  // Block until flush lock acquired (must succeed for save/predict)
  while (!__sync_bool_compare_and_swap(&flush_lock, 0, 1)) { PAUSE_SILO; }

  while (batch_tail < batch_head) {
    uint64_t slot = batch_tail & batch_mask;
    MarkovBatchRecord rec = batch_buffer[slot];
    batch_tail++;
    apply_record(rec);
  }

  release_flush();
}

// ================================================================
// Predict — flushes pending records first for up-to-date view
// ================================================================
void MarkovPredictor::predict(const uint64_t* first_k_shards, uint64_t k,
                               std::unordered_set<uint64_t>& predicted,
                               uint64_t max_count) {
  predicted.clear();
  if (k == 0) return;

  // Ensure pending batch records are visible
  flush();

  uint64_t state_hash = hash_state(first_k_shards, k);
  uint64_t idx = state_hash & table_mask;

  for (uint64_t i = 0; i < MARKOV_TABLE_SIZE; i++) {
    MarkovEntry* e = &table[(idx + i) & table_mask];
    if (e->state_hash == state_hash) {
      uint64_t added = 0;
      for (uint64_t j = 0; j < MARKOV_PREDICT_TOP && added < max_count; j++) {
        if (e->next_shard_id[j] != 0) {
          predicted.insert(e->next_shard_id[j]); added++;
        }
      }
      return;
    }
    if (e->state_hash == 0) break;
  }
}

// ================================================================
// Save / Load
// ================================================================
bool MarkovPredictor::save(const char* filepath) {
  flush();
  FILE* f = fopen(filepath, "wb");
  if (!f) return false;
  uint64_t ver = 1;
  fwrite(&ver, sizeof(ver), 1, f);
  fwrite(&total_observations, sizeof(total_observations), 1, f);
  uint64_t count = 0;
  for (uint64_t i = 0; i < MARKOV_TABLE_SIZE; i++)
    if (table[i].state_hash) count++;
  fwrite(&count, sizeof(count), 1, f);
  for (uint64_t i = 0; i < MARKOV_TABLE_SIZE; i++)
    if (table[i].state_hash)
      fwrite(&table[i], sizeof(MarkovEntry), 1, f);
  fclose(f);
  return true;
}

bool MarkovPredictor::load(const char* filepath) {
  FILE* f = fopen(filepath, "rb");
  if (!f) return false;
  uint64_t ver;
  fread(&ver, sizeof(ver), 1, f);
  if (ver != 1) { fclose(f); return false; }
  fread(&total_observations, sizeof(total_observations), 1, f);
  uint64_t count;
  fread(&count, sizeof(count), 1, f);
  for (uint64_t i = 0; i < count; i++) {
    MarkovEntry entry;
    fread(&entry, sizeof(MarkovEntry), 1, f);
    uint64_t idx = entry.state_hash & table_mask;
    for (uint64_t j = 0; j < MARKOV_TABLE_SIZE; j++) {
      uint64_t pos = (idx + j) & table_mask;
      if (table[pos].state_hash == 0) {
        table[pos] = entry; entry_count++; break;
      }
    }
  }
  fclose(f);
  return true;
}

MarkovPredictor markov_predictor;

#endif  // CC_ALG == PHCC
