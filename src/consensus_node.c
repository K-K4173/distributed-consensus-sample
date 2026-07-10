#include <margo.h>
#include <mercury_proc_string.h>
#include <assert.h>
#include <string.h>
#include <pthread.h>
#include <time.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>

#define MAX_LOG 1024

MERCURY_GEN_PROC(log_entry_t,
    ((int32_t)(term))\
    ((int32_t)(cmd)))

MERCURY_GEN_PROC(vote_request_in_t,
    ((int32_t)(term))\
    ((hg_string_t)(candidate_id))\
    ((int32_t)(last_log_index))\
    ((int32_t)(last_log_term)))

MERCURY_GEN_PROC(vote_request_out_t,
    ((int32_t)(term))\
    ((int32_t)(vote_granted)))

MERCURY_GEN_PROC(append_entries_in_t,
    ((int32_t)(term))\
    ((hg_string_t)(leader_id))\
    ((int32_t)(prev_log_index))\
    ((int32_t)(prev_log_term))\
    ((log_entry_t)(entry))\
    ((int32_t)(leader_commit)))


MERCURY_GEN_PROC(append_entries_out_t,
    ((int32_t)(term))\
    ((int32_t)(success)))

typedef enum {
    FOLLOWER = 0,
    CANDIDATE = 1,
    LEADER = 2
} node_role_t;

struct env {
    margo_instance_id mid;
    hg_id_t vote_request_rpc;
    hg_id_t append_entries_rpc;

    char my_id[128];
    char leader_id[128];
    
    int current_term;
    char voted_for[128];
    node_role_t role;

    pthread_mutex_t mu;
    double heartbeat_timeout;

    int n_peers;
    char **peer_ids;
    hg_addr_t *peer_addrs;

    log_entry_t log[MAX_LOG];
    int log_len;

    double next_add_time;

    int commit_index;
    int *next_index;
    int *match_index;

} env;


static double get_time(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec + (double)ts.tv_nsec / 1e9;
}

static int rand_ms(int l, int h){
    return l + (rand() % (h - l + 1));
}

static void reset_election_timeout(void) {
    // int ms = rand_ms(300, 600);
    int ms = rand_ms(500, 1500);
    env.heartbeat_timeout = get_time() + (double)ms / 1000.0;
}

static int last_log_index_nolock(void) {
    return env.log_len; // 0なら空
}

static int last_log_term_nolock(void) {
    if (env.log_len <= 0) return 0;
    return env.log[env.log_len].term;
}

static void leader_advance_commit_nolock(void) {
    int majority = ((env.n_peers + 1) / 2) + 1;

    for (int N = env.log_len; N > env.commit_index; --N) {
        int cnt = 1;
        for (int i = 0; i < env.n_peers; i++) {
            if (env.match_index[i] >= N) cnt++;
        }
        if (cnt >= majority && env.log[N].term == env.current_term) {
            env.commit_index = N;
            break;
        }
    }
}

static void send_catchup_all(int i) {
    if (env.peer_addrs[i] == HG_ADDR_NULL) {
        margo_addr_lookup(env.mid, env.peer_ids[i], &env.peer_addrs[i]);
    }
    if (env.peer_addrs[i] == HG_ADDR_NULL) return;

    while (1) {
        append_entries_in_t in;
        int term_snapshot;

        pthread_mutex_lock(&env.mu);
        if (env.role != LEADER) { pthread_mutex_unlock(&env.mu); return; }

        term_snapshot = env.current_term;
        int ni = env.next_index[i];
        int prev = ni - 1;

        in.term = term_snapshot;
        in.leader_id = (hg_string_t)env.my_id;
        in.prev_log_index = prev;
        in.prev_log_term  = (prev == 0) ? 0 : env.log[prev].term;
        in.leader_commit  = env.commit_index;

        if (ni <= env.log_len) in.entry = env.log[ni];
        else { in.entry.term = 0; in.entry.cmd = 0; }

        pthread_mutex_unlock(&env.mu);

        hg_handle_t h;
        if (margo_create(env.mid, env.peer_addrs[i], env.append_entries_rpc, &h) != HG_SUCCESS) {
            return;
        }

        margo_request req;
        hg_return_t ret = margo_iforward_timed(h, &in, 20.0, &req);
        if (ret != HG_SUCCESS) { margo_destroy(h); return; }

        hg_return_t r = margo_wait(req);
        if (r != HG_SUCCESS) { margo_destroy(h); return; }

        append_entries_out_t out;
        if (margo_get_output(h, &out) != HG_SUCCESS) { margo_destroy(h); return; }

        pthread_mutex_lock(&env.mu);

        if (out.term > env.current_term) {
            env.current_term = out.term;
            env.role = FOLLOWER;
            env.voted_for[0] = '\0';
            env.leader_id[0] = '\0';
            reset_election_timeout();
            pthread_mutex_unlock(&env.mu);

            margo_free_output(h, &out);
            margo_destroy(h);
            return;
        }

        if (env.role != LEADER || env.current_term != term_snapshot) {
            pthread_mutex_unlock(&env.mu);
            margo_free_output(h, &out);
            margo_destroy(h);
            return;
        }

        if (out.success) {
            int ni = env.next_index[i];

            if (ni <= env.log_len) {
                env.match_index[i] = ni;
                env.next_index[i] = ni + 1;
                leader_advance_commit_nolock();
            }
            pthread_mutex_unlock(&env.mu);

            margo_free_output(h, &out);
            margo_destroy(h);

            pthread_mutex_lock(&env.mu);
            int done = (env.next_index[i] > env.log_len);
            pthread_mutex_unlock(&env.mu);
            if (done) return;

            continue;
        } else {
            if (env.next_index[i] > 1) env.next_index[i]--;
            pthread_mutex_unlock(&env.mu);

            margo_free_output(h, &out);
            margo_destroy(h);
            continue;
        }
    }
}



static void vote_request(hg_handle_t h);
DECLARE_MARGO_RPC_HANDLER(vote_request)

static void vote_request(hg_handle_t h)
{
    vote_request_in_t in;
    vote_request_out_t out;
    hg_return_t ret;

    ret = margo_get_input(h, &in);
    assert(ret == HG_SUCCESS);

    pthread_mutex_lock(&env.mu);

    out.term = env.current_term;
    out.vote_granted = 0;

    if (in.term > env.current_term) {
        env.current_term = in.term;
        env.role = FOLLOWER;
        env.voted_for[0] = '\0';
        env.leader_id[0] = '\0';
        out.term = env.current_term;
    }

    if (in.term < env.current_term) {
    out.vote_granted = 0;
    } else {
        int my_last_idx = last_log_index_nolock();
        int my_last_term = last_log_term_nolock();

        int ok_log = 0;
        if (in.last_log_term > my_last_term) ok_log = 1;
        else if (in.last_log_term == my_last_term && in.last_log_index >= my_last_idx) ok_log = 1;

        if (ok_log && (env.voted_for[0] == '\0' || strcmp(env.voted_for, in.candidate_id) == 0)) {
            strncpy(env.voted_for, in.candidate_id, sizeof(env.voted_for)-1);
            env.voted_for[sizeof(env.voted_for)-1] = '\0';
            out.vote_granted = 1;

            reset_election_timeout();
        }

        out.term = env.current_term;
    }
    
    pthread_mutex_unlock(&env.mu);

    ret = margo_respond(h, &out);
    assert(ret == HG_SUCCESS);

    margo_free_input(h, &in);
    margo_destroy(h);

}
DEFINE_MARGO_RPC_HANDLER(vote_request)

static void append_entries(hg_handle_t h);
DECLARE_MARGO_RPC_HANDLER(append_entries)

static void append_entries(hg_handle_t h) {
    append_entries_in_t in;
    append_entries_out_t out;
    hg_return_t ret;

    ret = margo_get_input(h, &in);
    assert(ret == HG_SUCCESS);

    pthread_mutex_lock(&env.mu);

    out.term = env.current_term;
    out.success = 0;

    if (in.term > env.current_term) {
        env.current_term = in.term;
        env.role = FOLLOWER;
        env.voted_for[0] = '\0';
        out.term = env.current_term;
    }

    if (in.term < env.current_term) {
        out.success = 0;
    } else {
        env.role = FOLLOWER;
        strncpy(env.leader_id, in.leader_id, sizeof(env.leader_id)-1);
        env.leader_id[sizeof(env.leader_id)-1] = '\0';
        
        reset_election_timeout();

        int ok = 0;
        if (in.prev_log_index > env.log_len) {
            ok = 0;
        } else if (in.prev_log_index == 0) {
            ok = (in.prev_log_term == 0);
        } else {
            ok = (env.log[in.prev_log_index].term == in.prev_log_term);
        }

        if (ok) {
            if (in.entry.term != 0) {
                int idx = in.prev_log_index + 1;
                if (idx <= env.log_len && env.log[idx].term != in.entry.term) {
                    env.log_len = in.prev_log_index;
                }
                if (idx == env.log_len + 1 && env.log_len < MAX_LOG - 1) {
                    env.log_len = idx;
                    env.log[idx] = in.entry;
                }
            }
            if (in.leader_commit > env.commit_index) {
                env.commit_index = (in.leader_commit < env.log_len) ? in.leader_commit : env.log_len;
            }
            out.success = 1;
        } else {
            out.success = 0;
        }
        out.term = env.current_term;
    }

    pthread_mutex_unlock(&env.mu);

    ret = margo_respond(h, &out);
    assert(ret == HG_SUCCESS);

    margo_free_input(h, &in);
    margo_destroy(h);
}
DEFINE_MARGO_RPC_HANDLER(append_entries)

static void lookup_peer(void) {
    env.peer_addrs = calloc(env.n_peers, sizeof(hg_addr_t));
    for (int i = 0; i < env.n_peers; i++){
        hg_return_t ret = margo_addr_lookup(env.mid, env.peer_ids[i], &env.peer_addrs[i]);
        if (ret != HG_SUCCESS) {
            env.peer_addrs[i] = HG_ADDR_NULL;
        }
    }
}

static int send_request_vote_all(int term) {
    int votes = 1;

    for (int i = 0; i < env.n_peers; i++) {
        if (env.peer_addrs[i] == HG_ADDR_NULL) {
            margo_addr_lookup(env.mid, env.peer_ids[i], &env.peer_addrs[i]);
        }
        if (env.peer_addrs[i] == HG_ADDR_NULL) continue;

        hg_handle_t h;
        if (margo_create(env.mid, env.peer_addrs[i], env.vote_request_rpc, &h) != HG_SUCCESS) {
            continue;
        }

        vote_request_in_t in;
        in.term = term;
        in.candidate_id = (hg_string_t)env.my_id;

        pthread_mutex_lock(&env.mu);
        in.last_log_index = last_log_index_nolock();
        in.last_log_term  = last_log_term_nolock();
        pthread_mutex_unlock(&env.mu);

        margo_request req;
        hg_return_t ret = margo_iforward_timed(h, &in, 20.0, &req);//20ms
        if (ret != HG_SUCCESS) {
            margo_destroy(h);
            continue;
        }

        hg_return_t r = margo_wait(req);
        if (r == HG_TIMEOUT) {
            margo_destroy(h);
            continue;
        }
        if (r != HG_SUCCESS) {
            margo_destroy(h);
            continue;
        }

        vote_request_out_t out;
        if (margo_get_output(h, &out) == HG_SUCCESS) {

            pthread_mutex_lock(&env.mu);
            if (out.term > env.current_term) {
                printf("[RV] Node %s found higher term %d (was %d), reverting to FOLLOWER.\n", env.my_id, out.term, env.current_term);
                env.current_term = out.term;
                env.role = FOLLOWER;
                env.voted_for[0] = '\0';
                reset_election_timeout();
                pthread_mutex_unlock(&env.mu);
                margo_free_output(h, &out);
                margo_destroy(h);
                return -1;
            }
            pthread_mutex_unlock(&env.mu);

            if (out.vote_granted) votes++;
            margo_free_output(h, &out);
        }
        margo_destroy(h);
    }
    return votes;
}

static void send_heartbeat_all(void) {
    for (int i = 0; i < env.n_peers; i++) {
        send_catchup_all(i);
    }
}

static void* election_thread(void *arg) {
    while (1) {
        usleep(20 * 1000);

        pthread_mutex_lock(&env.mu);
        node_role_t role = env.role;
        double deadline = env.heartbeat_timeout;
        pthread_mutex_unlock(&env.mu);

        if (role == LEADER) {
            continue;
        }
        if (get_time() >= deadline) {
            pthread_mutex_lock(&env.mu);
            printf("Node %s election timeout, starting election for term %d.\n", env.my_id, env.current_term + 1);
            env.role = CANDIDATE;
            env.current_term += 1;

            strncpy(env.voted_for, env.my_id, sizeof(env.voted_for)-1);
            env.voted_for[sizeof(env.voted_for)-1] = '\0';
            
            int term = env.current_term;
            reset_election_timeout();
            pthread_mutex_unlock(&env.mu);

            int votes = send_request_vote_all(term);

            pthread_mutex_lock(&env.mu);
            if (votes == -1) {
                pthread_mutex_unlock(&env.mu);
                continue;
            }
            if (env.role == CANDIDATE && votes >= ((env.n_peers + 1) / 2) + 1 && env.current_term == term) {
                env.role = LEADER;
                printf("Node %s became LEADER for term %d with %d votes.\n", env.my_id, term, votes);
                for (int i = 0; i < env.n_peers; i++) {
                    env.next_index[i] = env.log_len + 1;
                    env.match_index[i] = 0;
                }
                env.commit_index = 0;
                strncpy(env.leader_id, env.my_id, sizeof(env.leader_id)-1);
                env.leader_id[sizeof(env.leader_id)-1] = '\0';
            } else {
                printf("Node %s failed to become LEADER for term %d (got %d votes).\n", env.my_id, term, votes);
                env.role = FOLLOWER;
                env.voted_for[0] = '\0';
            }
            pthread_mutex_unlock(&env.mu);
        }
    }
    return NULL;
}

static void* heartbeat_thread(void *arg) {
    while (1) {
        usleep(150 * 1000); // 150ms

        pthread_mutex_lock(&env.mu);
        node_role_t role = env.role;
        int term = env.current_term;
        pthread_mutex_unlock(&env.mu);

        if (role == LEADER) {
            double now = get_time();
            pthread_mutex_lock(&env.mu);
            if (now >= env.next_add_time) {
                if (env.log_len < MAX_LOG - 1) {
                    env.log_len++;
                    env.log[env.log_len].term = env.current_term;
                    env.log[env.log_len].cmd = env.log_len;
                    printf("Leader %s adding log entry %d for term %d with command %d.\n", env.my_id, env.log_len, env.log[env.log_len].term, env.log[env.log_len].cmd);
                }
                env.next_add_time = now + 1.0;
            }
            pthread_mutex_unlock(&env.mu);

            send_heartbeat_all();
        }

    }
    return NULL;
}


int main(int argc, char **argv) {
    if (argc < 2) {
        fprintf(stderr, "Usage: %s <my_address> [peer_address1 peer_address2 ...]\n", argv[0]);
        return EXIT_FAILURE;
    }

    memset(&env, 0, sizeof(env));
    pthread_mutex_init(&env.mu, NULL);

    srand((unsigned)time(NULL) ^ (unsigned)getpid());//?

    strncpy(env.my_id, argv[1], sizeof(env.my_id) - 1);
    env.my_id[sizeof(env.my_id) - 1] = '\0';

    env.n_peers = argc - 2;
    if (env.n_peers > 0) {
        env.peer_ids = &argv[2];
    } else {
        env.peer_ids = NULL;
    }

    env.current_term = 0;
    env.role = FOLLOWER;
    env.voted_for[0] = '\0';
    env.leader_id[0] = '\0';

    env.log_len = 0;
    env.log[0].term = 0;
    env.log[0].cmd = 0;
    env.next_add_time = get_time() + 1.0;

    env.commit_index = 0;
    env.next_index = calloc(env.n_peers, sizeof(int));
    env.match_index = calloc(env.n_peers, sizeof(int));
    for (int i = 0; i < env.n_peers; i++) {
        env.next_index[i] = 1;
        env.match_index[i] = 0;
    }

    pthread_mutex_lock(&env.mu);
    reset_election_timeout();
    pthread_mutex_unlock(&env.mu);

    env.mid = margo_init(env.my_id, MARGO_SERVER_MODE, 1, 10);
        if (env.mid == MARGO_INSTANCE_NULL)
                fprintf(stderr, "margo_init failed, abort\n"), exit(1);
    env.vote_request_rpc = MARGO_REGISTER(env.mid, "vote_request", vote_request_in_t, 
        vote_request_out_t, vote_request);
    env.append_entries_rpc = MARGO_REGISTER(env.mid, "append_entries", append_entries_in_t,
        append_entries_out_t, append_entries);

    lookup_peer();
    pthread_t thread1, thread2;
    pthread_create(&thread1, NULL, election_thread, NULL);
    pthread_create(&thread2, NULL, heartbeat_thread, NULL);
    pthread_detach(thread1);
    pthread_detach(thread2);
    
    margo_wait_for_finalize(env.mid);
}