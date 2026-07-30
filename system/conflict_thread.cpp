#include "global.h"
#include "thread.h"
#include "conflict_thread.h"
#include "msg_queue.h"

RC ConflictThread::run() {
    tsetup();
    printf("Running ConflictThread %ld\n",_thd_id);

    uint64_t last_time = get_sys_clock(), now_time;
    while (!simulation->is_done()){
        now_time = get_sys_clock();
        if (now_time - last_time > g_conflict_send_interval) {
#if CC_ALG == HDCC
            cc_selector.update_ccselector();
#elif CC_ALG == PHCC
            // PHCC does not use conflict broadcasting.
            // Prediction is based on active transaction tracking
            // and per-key conflict statistics updated on abort.
#endif
            last_time = now_time;
        }
    }

    printf("FINISH %ld:%ld\n",_node_id,_thd_id);
	fflush(stdout);
    return FINISH;
}

void ConflictThread::setup() {
}