#include <bits/stdc++.h>
#include <pthread.h>
#include <unistd.h>
#include <sys/time.h>
#include <chrono>
#include <iomanip>

using namespace std;

static const int MAX_OVERS = 20;
static const int BALLS_PER_OVER = 6;
static const int MAX_WICKETS = 10;
static const int MAX_FIELDERS = 10;
static const double PI = acos(-1.0);

static const double PROB_CHASING_WIN = 0.35;
static const double PROB_TIE = 0.02;
static const double PROB_FIRST_INNINGS_WIN = 1.00 - (PROB_CHASING_WIN + PROB_TIE);

enum PitchCondition { BATTING_FRIENDLY, BOWLING_FRIENDLY, BALANCED };
enum BatStyle { ATTACKING, DEFENSIVE, BAL };

struct Player {
    int id;
    string name;
    string team;
    BatStyle bat_style;
    int expected_balls;
    int max_runs;
    int runs;
    int balls_faced;
    int fours;
    int sixes;
    bool is_out;
    bool has_batted;
    string dismissal;
    int balls_bowled;
    int runs_conceded;
    int wickets_taken;
};

struct FielderPos {
    int player_id;
    double r;
    double theta;
};

struct DeliveryOutcome {
    int runs;
    bool is_wide;
    bool is_noball;
    bool is_wicket;
    bool is_runout;
    string event_tag;
};

struct GanttEntry {
    int absolute_ball;   
    int over;
    int ball;            
    string bowler;
    string batsman;
    string event;
    int runs_scored;
    int score_after;
    int wickets_after;
    string fielder1;
    string fielder2;
    bool wide;
    bool no_ball;
};

struct WaitRecord {
    string name;
    long long queue_enter_ms;
    long long crease_acquired_ms;
    int expected_balls;
};

class Semaphore {
    std::mutex mtx;
    std::condition_variable cv;
    int count;
public:
    Semaphore(int init_count = 0) : count(init_count) {}
    void wait() {
        std::unique_lock<std::mutex> lock(mtx);
        cv.wait(lock, [this]() { return count > 0; });
        count--;
    }
    void post() {
        std::unique_lock<std::mutex> lock(mtx);
        count++;
        cv.notify_one();
    }
};

PitchCondition g_pitch;
thread_local mt19937 rng(std::random_device{}());

static Player teamA[11];
static Player teamB[11];

struct SJFComparator {
    bool operator()(Player* a, Player* b) const {
        return a->expected_balls < b->expected_balls;
    }
};

struct BatsmanArg;

struct InningsState {
    pthread_mutex_t pitch_mutex;
    pthread_mutex_t score_mutex;
    pthread_mutex_t end1_mutex;
    pthread_mutex_t end2_mutex;
    pthread_mutex_t signal_mutex;
    pthread_mutex_t log_mutex;
    pthread_mutex_t gantt_mutex;
    pthread_mutex_t queue_mutex;
    pthread_mutex_t delivery_mutex;
    pthread_mutex_t wait_mutex;
    pthread_mutex_t scheduler_mutex;

    Semaphore crease_semaphore;
    Semaphore ball_bowled_sem;
    Semaphore ball_hit_sem;
    Semaphore over_done_sem;

    pthread_cond_t ball_hit_cond;
    pthread_cond_t bowler_turn_cond;

    atomic<int> score;
    atomic<int> wickets;
    atomic<int> balls_bowled;       
    atomic<int> total_deliveries;   
    atomic<bool> ball_in_air;
    atomic<bool> innings_over;
    atomic<bool> catch_taken;
    atomic<int> current_over;
    atomic<int> live_bat_count;
    atomic<bool> last_ball_legal;
    atomic<bool> runout_opportunity;
    
    // Explicitly track extras and runouts to balance the scorecard math
    atomic<int> extras;
    atomic<int> run_outs;

    string current_bowler_name;
    int current_ball;        
    int active_bowler_id;

    vector<GanttEntry> gantt_log;
    vector<string> event_log;
    vector<WaitRecord> wait_records;
    priority_queue<Player*, vector<Player*>, SJFComparator> batting_queue;

    int target;
    vector<FielderPos> field;
    pthread_t bat_threads[11];
    BatsmanArg* bat_args_ptr;
    Player* current_bowling_team;

    int bowler_extra_runs[11];

    InningsState() : crease_semaphore(2), ball_bowled_sem(0), ball_hit_sem(0), over_done_sem(0),
                     score(0), wickets(0), balls_bowled(0), total_deliveries(0), ball_in_air(false),
                     innings_over(false), catch_taken(false), current_over(0), live_bat_count(0),
                     last_ball_legal(true), runout_opportunity(false), extras(0), run_outs(0), 
                     current_ball(0), active_bowler_id(-1), target(0) {
        pthread_mutex_init(&pitch_mutex, NULL);
        pthread_mutex_init(&score_mutex, NULL);
        pthread_mutex_init(&end1_mutex, NULL);
        pthread_mutex_init(&end2_mutex, NULL);
        pthread_mutex_init(&signal_mutex, NULL);
        pthread_mutex_init(&log_mutex, NULL);
        pthread_mutex_init(&gantt_mutex, NULL);
        pthread_mutex_init(&queue_mutex, NULL);
        pthread_mutex_init(&delivery_mutex, NULL);
        pthread_mutex_init(&wait_mutex, NULL);
        pthread_mutex_init(&scheduler_mutex, NULL);
        pthread_cond_init(&ball_hit_cond, NULL);
        pthread_cond_init(&bowler_turn_cond, NULL);
        memset(bowler_extra_runs, 0, sizeof(bowler_extra_runs));
    }

    ~InningsState() {
        pthread_mutex_destroy(&pitch_mutex);
        pthread_mutex_destroy(&score_mutex);
        pthread_mutex_destroy(&end1_mutex);
        pthread_mutex_destroy(&end2_mutex);
        pthread_mutex_destroy(&signal_mutex);
        pthread_mutex_destroy(&log_mutex);
        pthread_mutex_destroy(&gantt_mutex);
        pthread_mutex_destroy(&queue_mutex);
        pthread_mutex_destroy(&delivery_mutex);
        pthread_mutex_destroy(&wait_mutex);
        pthread_mutex_destroy(&scheduler_mutex);
        pthread_cond_destroy(&ball_hit_cond);
        pthread_cond_destroy(&bowler_turn_cond);
    }
};

struct BatsmanArg {
    InningsState* st;
    Player* me;
    Player* bowling_team;
};

struct BowlerArg {
    InningsState* st;
    Player* me;
};

long long now_ms() {
    struct timeval tv;
    gettimeofday(&tv, NULL);
    return (tv.tv_sec * 1000LL) + (tv.tv_usec / 1000);
}

string get_timestamp() {
    auto now = chrono::system_clock::now();
    auto ms = chrono::duration_cast<chrono::milliseconds>(now.time_since_epoch()) % 1000;
    time_t t = chrono::system_clock::to_time_t(now);
    struct tm tm_info;
    localtime_s(&tm_info,&t); 
    char buf[30];
    strftime(buf, 30, "%H:%M:%S", &tm_info);
    ostringstream oss;
    oss << buf << "." << setfill('0') << setw(3) << ms.count();
    return oss.str();
}

string format_over(int ov, int bl, bool is_extra) {
    string s = to_string(ov) + ".";
    if (is_extra) {
        s += "E";
    } else {
        s += to_string(bl);
        if (bl == 6) s += "(" + to_string(ov + 1) + ")";
    }
    return s;
}

void log_event(InningsState* st, const string& msg) {
    pthread_mutex_lock(&st->log_mutex);
    cout << msg << "\n";
    st->event_log.push_back(msg);
    pthread_mutex_unlock(&st->log_mutex);
}

string fmt(const string& tag, const string& msg) {
    ostringstream oss;
    oss << "[" << get_timestamp() << "] " << left << setw(18) << ("[" + tag + "]") << "  " << msg;
    return oss.str();
}

string pitch_name(PitchCondition p) {
    if (p == BATTING_FRIENDLY) return "Batting-Friendly";
    if (p == BOWLING_FRIENDLY) return "Bowling-Friendly";
    return "Balanced";
}

void build_team(Player* team, const string& prefix, const string& tname) {
    BatStyle styles[11] = {ATTACKING, ATTACKING, BAL, BAL, BAL, DEFENSIVE, DEFENSIVE, DEFENSIVE, DEFENSIVE, DEFENSIVE, DEFENSIVE};
    int exp_balls[11] = {120, 110, 100, 90, 80, 70, 60, 50, 40, 30, 20};
    int m_runs[11] = {100, 100, 80, 80, 60, 50, 40, 30, 20, 15, 10};

    for (int i = 0; i < 11; i++) {
        team[i].id = i + 1;
        team[i].name = prefix + to_string(i + 1);
        team[i].team = tname;
        team[i].bat_style = styles[i];
        team[i].expected_balls = exp_balls[i];
        team[i].max_runs = m_runs[i];
        team[i].runs = 0;
        team[i].balls_faced = 0;
        team[i].fours = 0;
        team[i].sixes = 0;
        team[i].is_out = false;
        team[i].has_batted = false;
        team[i].dismissal = "";
        team[i].balls_bowled = 0;
        team[i].runs_conceded = 0;
        team[i].wickets_taken = 0;
    }
}

void setup_field(InningsState* st, PitchCondition pitch) {
    st->field.clear();
    vector<pair<double,double>> positions;

    if (pitch == BOWLING_FRIENDLY) {
        positions = {{0.25, 30}, {0.28, 55}, {0.35, 80}, {0.40, 150}, {0.40, 200}, {0.38, 250}, {0.35, 300}, {0.75, 130}, {0.80, 230}, {0.78, 310}};
    } else if (pitch == BATTING_FRIENDLY) {
        positions = {{0.30, 30}, {0.40, 80}, {0.40, 150}, {0.38, 210}, {0.38, 250}, {0.35, 300}, {0.72, 100}, {0.80, 160}, {0.82, 230}, {0.79, 320}};
    } else {
        positions = {{0.28, 30}, {0.38, 70}, {0.42, 130}, {0.40, 210}, {0.38, 260}, {0.35, 310}, {0.76, 100}, {0.80, 180}, {0.82, 240}, {0.78, 330}};
    }

    for (int i = 0; i < 10; i++) {
        FielderPos fp;
        fp.player_id = i + 1;
        fp.r = positions[i].first;
        fp.theta = positions[i].second * PI / 180.0;
        st->field.push_back(fp);
    }
}

pair<int,int> find_nearest_fielders(InningsState* st, double land_r, double land_theta) {
    auto polar_dist = [&](const FielderPos& fp) {
        double dtheta = fabs(fp.theta - land_theta);
        if (dtheta > PI) dtheta = 2*PI - dtheta;
        return sqrt(fp.r*fp.r + land_r*land_r - 2*fp.r*land_r*cos(dtheta));
    };

    vector<pair<double,int>> dists;
    for (int i = 0; i < (int)st->field.size(); i++) {
        dists.push_back({polar_dist(st->field[i]), i});
    }
    sort(dists.begin(), dists.end());
    return {dists[0].second, dists[1].second};
}

DeliveryOutcome generate_outcome(Player* me, PitchCondition pitch, int over, int wkts, int cur_score, int target) {
    DeliveryOutcome out = {0, false, false, false, false, "DOT"};
    
    double p_wide = 3.5, p_noball = 0.8, p_dot = 32.7, p_one = 32.0, p_two = 6.5, p_four = 10.5, p_six = 5.5, p_wkt = 4.8, p_runout = 3.7;

    if (pitch == BOWLING_FRIENDLY) {
        p_dot += 3.0; p_wkt += 0.5; p_four -= 1.0; p_six -= 1.0;
    } else if (pitch == BATTING_FRIENDLY) {
        p_four += 2.0; p_six += 1.0; p_wkt -= 0.5; p_dot -= 2.0;
    }

    if (me->bat_style == ATTACKING) {
        p_six += 2.0; p_four += 2.0; p_dot -= 3.0;
    } else if (me->bat_style == DEFENSIVE) {
        p_dot += 4.0; p_one += 3.0; p_six -= 2.0; p_four -= 1.0;
    }

    if (over <= 6) {
        p_four += 2.0; p_dot -= 2.0;
    } else if (over >= 16) {
        p_six += 3.0; p_four += 2.0; p_wkt += 1.0; p_dot -= 3.0;
    }

    if (me->runs >= me->max_runs) {
        p_wkt += 1.0;
        p_dot += 2.0;
    }

    if (target > 0) {
        int balls_left = max(1, (MAX_OVERS - over) * 6);
        int needed = target - cur_score;
        double req_rate = (double)needed / balls_left;

        if (req_rate > 1.8) {
            p_six += 5.0; p_four += 4.0; p_dot -= 6.0; p_wkt += 1.2;
        } else if (req_rate > 1.3) {
            p_four += 3.0; p_two += 2.0; p_dot -= 3.0; p_wkt += 0.5;
        } else if (req_rate < 0.8) {
            p_dot += 5.0; p_wkt -= 1.0; p_four -= 2.0;
        }
    }

    auto clamp0 = [](double& v){ if (v < 0.1) v = 0.1; };
    clamp0(p_wide); clamp0(p_noball); clamp0(p_dot); clamp0(p_one); clamp0(p_two); clamp0(p_four); clamp0(p_six); clamp0(p_wkt); clamp0(p_runout);

    double total = p_wide + p_noball + p_dot + p_one + p_two + p_four + p_six + p_wkt + p_runout;
    double roll = ((double)(rng() % 100000)) / 100000.0 * total;

    double cum = 0;
    if ((cum += p_wide) >= roll) { out.is_wide = true; out.runs = 1; out.event_tag = "WIDE"; return out; }
    if ((cum += p_noball) >= roll) { out.is_noball = true; out.runs = 1; out.event_tag = "NOBALL"; return out; }
    if ((cum += p_dot) >= roll) { out.event_tag = "DOT"; out.runs = 0; return out; }
    if ((cum += p_one) >= roll) { out.event_tag = "RUN"; out.runs = 1; return out; }
    if ((cum += p_two) >= roll) { out.event_tag = "RUN"; out.runs = 2; return out; }
    if ((cum += p_four) >= roll) { out.event_tag = "FOUR"; out.runs = 4; return out; }
    if ((cum += p_six) >= roll) { out.event_tag = "SIX"; out.runs = 6; return out; }
    if ((cum += p_wkt) >= roll) { out.is_wicket = true; out.event_tag = "WICKET"; return out; }
    out.is_runout = true; out.event_tag = "RUNOUT";
    return out;
}

struct ThirdUmpireArg {
    InningsState* st;
    bool* decision_out;
    Player* batsman;
    bool* done;
};

void* third_umpire_thread(void* arg) {
    ThirdUmpireArg* ta = (ThirdUmpireArg*)arg;
    InningsState* st = ta->st;
    log_event(st, fmt("THIRD-UMPIRE", "Reviewing run-out ... checking replays ..."));
    usleep(50000);
    bool out = (rng() % 100) < 15;
    *ta->decision_out = out;
    if (out) {
        log_event(st, fmt("THIRD-UMPIRE", "Decision: OUT  --  " + ta->batsman->name + " is RUN OUT!"));
        ta->batsman->is_out = true;
        ta->batsman->dismissal = "run out";
        st->wickets.fetch_add(1);
        st->run_outs.fetch_add(1); // Track explicitly for scorecard
    } else {
        log_event(st, fmt("THIRD-UMPIRE", "Decision: NOT OUT  --  " + ta->batsman->name + " is SAFE!"));
    }
    *ta->done = true;
    return NULL;
}

struct FielderArg {
    InningsState* st;
    int fielder_id;
};

void* fielder_behavior(void* arg) {
    FielderArg* fa = (FielderArg*)arg;
    InningsState* st = fa->st;
    int id = fa->fielder_id;

    while (!st->innings_over.load()) {
        pthread_mutex_lock(&st->signal_mutex);
        while (!st->ball_in_air.load() && !st->innings_over.load()) {
            struct timespec ts;
            clock_gettime(CLOCK_REALTIME, &ts);
            ts.tv_nsec += 800000000L;
            if (ts.tv_nsec >= 1000000000L) { ts.tv_sec++; ts.tv_nsec -= 1000000000L; }
            pthread_cond_timedwait(&st->ball_hit_cond, &st->signal_mutex, &ts);
        }

        if (st->innings_over.load()) {
            pthread_mutex_unlock(&st->signal_mutex);
            break;
        }
        
        bool in_air = st->ball_in_air.load();
        pthread_mutex_unlock(&st->signal_mutex);

        if (in_air) {
            if ((rng() % 400) == 0 && !st->catch_taken.load()) {
                bool expected = false;
                if (st->catch_taken.compare_exchange_strong(expected, true)) {
                    log_event(st, fmt("FIELDER-" + to_string(id), "DIVING CATCH! Fielder F" + to_string(id) + " takes it!"));
                    st->ball_in_air.store(false);
                    pthread_cond_broadcast(&st->ball_hit_cond);
                }
            }
            
            if (st->runout_opportunity.load()) {
                if (pthread_mutex_trylock(&st->end2_mutex) == 0) {
                    usleep(5000); 
                    pthread_mutex_unlock(&st->end2_mutex);
                }
            }
        }
        usleep(15000);
    }
    return NULL;
}

void* batsman_thread(void* arg) {
    BatsmanArg* ba = (BatsmanArg*)arg;
    InningsState* st = ba->st;
    Player* me = ba->me;

    long long q_enter = now_ms();
    pthread_mutex_lock(&st->wait_mutex);
    st->wait_records.push_back({me->name, q_enter, 0, me->expected_balls});
    pthread_mutex_unlock(&st->wait_mutex);

    log_event(st, fmt("SJF-QUEUE", me->name + " entered batting queue."));
    st->crease_semaphore.wait();
    long long crease_t = now_ms();

    me->has_batted = true;

    pthread_mutex_lock(&st->wait_mutex);
    for (auto& r : st->wait_records) {
        if (r.name == me->name && r.crease_acquired_ms == 0) {
            r.crease_acquired_ms = crease_t;
            break;
        }
    }
    pthread_mutex_unlock(&st->wait_mutex);
    log_event(st, fmt("CREASE-ENTER", me->name + " at crease."));

    while (!st->innings_over.load()) {
        st->ball_bowled_sem.wait();
        if (st->innings_over.load() || st->wickets.load() >= MAX_WICKETS) {
            st->ball_hit_sem.post();
            break;
        }

        pthread_mutex_lock(&st->delivery_mutex);
        string bowler_name = st->current_bowler_name;
        int ov = st->current_over.load();
        int bl = st->current_ball;   
        pthread_mutex_unlock(&st->delivery_mutex);

        double land_r = 0.2 + ((double)(rng() % 800)) / 1000.0;
        double land_theta = ((double)(rng() % 10000)) / 10000.0 * 2.0 * PI;

        pair<int, int> f_idx = find_nearest_fielders(st, land_r, land_theta);
        int f1i = f_idx.first;
        int f2i = f_idx.second;

        string fname1 = ba->bowling_team[st->field[f1i].player_id % 11].name;
        string fname2 = ba->bowling_team[st->field[f2i].player_id % 11].name;

        DeliveryOutcome outcome = generate_outcome(me, g_pitch, ov, st->wickets.load(), st->score.load(), st->target);

        st->last_ball_legal.store(!outcome.is_wide && !outcome.is_noball);

        int delivery_num = st->total_deliveries.fetch_add(1) + 1;

        GanttEntry ge;
        ge.absolute_ball  = delivery_num;
        ge.over           = ov;
        ge.ball           = (outcome.is_wide || outcome.is_noball) ? 0 : bl;
        ge.bowler         = bowler_name;
        ge.batsman        = me->name;
        ge.event          = outcome.event_tag;
        ge.runs_scored    = outcome.runs;
        ge.fielder1       = fname1;
        ge.fielder2       = fname2;
        ge.wide           = outcome.is_wide;
        ge.no_ball        = outcome.is_noball;
        ge.score_after    = 0;
        ge.wickets_after  = 0;
        
        string over_str = format_over(ov, bl, outcome.is_wide || outcome.is_noball);

        if (outcome.is_wide || outcome.is_noball) {
            pthread_mutex_lock(&st->score_mutex);
            st->score.fetch_add(1);
            st->extras.fetch_add(1);
            pthread_mutex_unlock(&st->score_mutex);

            pthread_mutex_lock(&st->gantt_mutex);
            st->bowler_extra_runs[st->active_bowler_id - 1]++;
            pthread_mutex_unlock(&st->gantt_mutex);

            string call = outcome.is_wide ? "WIDE!" : "NO BALL!";
            log_event(st, fmt("COMMENTATOR", "Over " + over_str + " | " + bowler_name + " to " + me->name + " -- " + call + " 1 penalty run."));

            if (st->target > 0 && st->score.load() >= st->target) {
                log_event(st, fmt("MATCH", "TARGET CHASED! Score: " + to_string(st->score.load()) + "/" + to_string(st->wickets.load())));
                st->innings_over.store(true);
            }

            ge.score_after   = st->score.load();
            ge.wickets_after = st->wickets.load();
            pthread_mutex_lock(&st->gantt_mutex);
            st->gantt_log.push_back(ge);
            pthread_mutex_unlock(&st->gantt_mutex);
            
            log_event(st, fmt("SYNOPSIS", "Over " + over_str + " | " + ge.bowler + " to " + ge.batsman + " | Event: " + ge.event + " | Score: " + to_string(ge.score_after) + "/" + to_string(ge.wickets_after)));

            st->ball_hit_sem.post();
            continue;
        }

        me->balls_faced++;

        if (outcome.is_runout) {
            st->runout_opportunity.store(true);
            
            pthread_mutex_lock(&st->signal_mutex);
            st->ball_in_air.store(true);
            pthread_cond_broadcast(&st->ball_hit_cond);
            pthread_mutex_unlock(&st->signal_mutex);

            log_event(st, fmt("RUN-OUT", me->name + " calls for a run -- acquiring end1_mutex..."));
            pthread_mutex_lock(&st->end1_mutex);
            usleep(2000); 

            if (pthread_mutex_trylock(&st->end2_mutex) != 0) {
                log_event(st, fmt("DEADLOCK", "*** DEADLOCK DETECTED: Circular wait!"));
                bool decision_out = false, done = false;
                ThirdUmpireArg ta = {st, &decision_out, me, &done};
                pthread_t tu_thread;
                pthread_create(&tu_thread, NULL, third_umpire_thread, &ta);
                pthread_join(tu_thread, NULL);

                if (decision_out) {
                    ge.event      = "RUNOUT";
                    ge.runs_scored = 0;
                    ge.score_after   = st->score.load();
                    ge.wickets_after = st->wickets.load();

                    log_event(st, fmt("COMMENTATOR", "Over " + over_str + " | " + bowler_name + " to " + me->name + " -- " + fname1 + " collects, relays to " + fname2 + "'s end -- RUN OUT!"));

                    pthread_mutex_lock(&st->gantt_mutex);
                    st->gantt_log.push_back(ge);
                    pthread_mutex_unlock(&st->gantt_mutex);
                    
                    log_event(st, fmt("SYNOPSIS", "Over " + over_str + " | " + ge.bowler + " to " + ge.batsman + " | Event: " + ge.event + " | Score: " + to_string(ge.score_after) + "/" + to_string(ge.wickets_after)));

                    st->runout_opportunity.store(false);
                    pthread_mutex_lock(&st->signal_mutex);
                    st->ball_in_air.store(false);
                    pthread_cond_broadcast(&st->ball_hit_cond);
                    pthread_mutex_unlock(&st->signal_mutex);

                    pthread_mutex_unlock(&st->end1_mutex);
                    st->ball_hit_sem.post();
                    st->crease_semaphore.post();
                    return NULL;
                } else {
                    // FIX: Batsman survived the runout! Add the run properly.
                    pthread_mutex_lock(&st->score_mutex);
                    st->score.fetch_add(1);
                    me->runs++;
                    pthread_mutex_unlock(&st->score_mutex);
                    ge.event = "RUN"; 
                    ge.runs_scored = 1;
                    log_event(st, fmt("COMMENTATOR", "Over " + over_str + " | " + bowler_name + " to " + me->name + " -- " + fname1 + " collects, relays to " + fname2 + "'s end -- SAFE! Run completed."));
                }
            } else {
                pthread_mutex_lock(&st->score_mutex);
                st->score.fetch_add(1);
                me->runs++;
                pthread_mutex_unlock(&st->score_mutex);
                pthread_mutex_unlock(&st->end2_mutex);
                ge.event = "RUN";
                ge.runs_scored = 1;
                log_event(st, fmt("COMMENTATOR", "Over " + over_str + " | " + bowler_name + " to " + me->name + " -- safely completes the run!"));
            }
            pthread_mutex_unlock(&st->end1_mutex);
            
            st->runout_opportunity.store(false);
            pthread_mutex_lock(&st->signal_mutex);
            st->ball_in_air.store(false);
            pthread_cond_broadcast(&st->ball_hit_cond);
            pthread_mutex_unlock(&st->signal_mutex);

        } else if (outcome.is_wicket) {
            int d = rng() % 3;
            string dism;
            if (d == 0) {
                dism = "bowled";
                log_event(st, fmt("COMMENTATOR", "Over " + over_str + " | " + bowler_name + " to " + me->name + " -- BOWLED! loses middle stump!"));
            } else if (d == 1) {
                dism = "caught " + fname1;
                pthread_mutex_lock(&st->signal_mutex);
                st->ball_in_air.store(true);
                pthread_cond_broadcast(&st->ball_hit_cond);
                pthread_mutex_unlock(&st->signal_mutex);
                usleep(50000);
                pthread_mutex_lock(&st->signal_mutex);
                st->ball_in_air.store(false);
                pthread_mutex_unlock(&st->signal_mutex);
                log_event(st, fmt("COMMENTATOR", "Over " + over_str + " | " + bowler_name + " to " + me->name + " -- CAUGHT! " + fname1 + " takes it!"));
            } else {
                dism = "lbw";
                log_event(st, fmt("COMMENTATOR", "Over " + over_str + " | " + bowler_name + " to " + me->name + " -- LBW! finger goes up!"));
            }
            me->is_out = true;
            me->dismissal = dism;
            st->wickets.fetch_add(1);

            ge.score_after   = st->score.load();
            ge.wickets_after = st->wickets.load();
            pthread_mutex_lock(&st->gantt_mutex);
            st->gantt_log.push_back(ge);
            pthread_mutex_unlock(&st->gantt_mutex);
            
            log_event(st, fmt("SYNOPSIS", "Over " + over_str + " | " + ge.bowler + " to " + ge.batsman + " | Event: " + ge.event + " | Score: " + to_string(ge.score_after) + "/" + to_string(ge.wickets_after)));

            st->ball_hit_sem.post();
            st->crease_semaphore.post();
            return NULL;

        } else {
            if (outcome.runs > 0) {
                if (outcome.event_tag == "SIX") {
                    pthread_mutex_lock(&st->signal_mutex);
                    st->ball_in_air.store(true);
                    pthread_cond_broadcast(&st->ball_hit_cond);
                    pthread_mutex_unlock(&st->signal_mutex);
                    usleep(50000);

                    pthread_mutex_lock(&st->signal_mutex);
                    st->ball_in_air.store(false);
                    bool caught = st->catch_taken.load();
                    pthread_mutex_unlock(&st->signal_mutex);

                    if (caught) {
                        me->is_out = true;
                        me->dismissal = "caught in deep";
                        st->wickets.fetch_add(1);
                        log_event(st, fmt("COMMENTATOR", "Over " + over_str + " | " + bowler_name + " to " + me->name + " -- launches over " + fname2 + " but BRILLIANTLY CAUGHT in the deep!"));

                        ge.score_after   = st->score.load();
                        ge.wickets_after = st->wickets.load();
                        ge.event = "WICKET";
                        ge.runs_scored = 0; // FIX: Ensure bowler isn't charged 6 runs for a deep catch
                        
                        pthread_mutex_lock(&st->gantt_mutex);
                        st->gantt_log.push_back(ge);
                        pthread_mutex_unlock(&st->gantt_mutex);
                        
                        log_event(st, fmt("SYNOPSIS", "Over " + over_str + " | " + ge.bowler + " to " + ge.batsman + " | Event: " + ge.event + " | Score: " + to_string(ge.score_after) + "/" + to_string(ge.wickets_after)));

                        st->ball_hit_sem.post();
                        st->crease_semaphore.post();
                        return NULL;
                    } else {
                        me->sixes++;
                        log_event(st, fmt("COMMENTATOR", "Over " + over_str + " | " + bowler_name + " to " + me->name + " -- SIX! Maximum!"));
                        pthread_mutex_lock(&st->score_mutex);
                        st->score.fetch_add(6);
                        me->runs += 6;
                        pthread_mutex_unlock(&st->score_mutex);
                    }
                } else if (outcome.event_tag == "FOUR") {
                    pthread_mutex_lock(&st->signal_mutex);
                    st->ball_in_air.store(false);
                    pthread_mutex_unlock(&st->signal_mutex);
                    me->fours++;
                    log_event(st, fmt("COMMENTATOR", "Over " + over_str + " | " + bowler_name + " to " + me->name + " -- FOUR! Races to the boundary."));
                    pthread_mutex_lock(&st->score_mutex);
                    st->score.fetch_add(4);
                    me->runs += 4;
                    pthread_mutex_unlock(&st->score_mutex);
                } else {
                    string field_zone = (st->field[f1i].r < 0.5 ? "inner circle" : "outfield");
                    log_event(st, fmt("COMMENTATOR", "Over " + over_str + " | " + bowler_name + " to " + me->name + " -- taps to " + fname1 + " (" + field_zone + ") for " + to_string(outcome.runs) + "."));
                    pthread_mutex_lock(&st->score_mutex);
                    st->score.fetch_add(outcome.runs);
                    me->runs += outcome.runs;
                    pthread_mutex_unlock(&st->score_mutex);
                }
            } else {
                string field_zone = (st->field[f1i].r < 0.5 ? "inner circle" : "outfield");
                log_event(st, fmt("COMMENTATOR", "Over " + over_str + " | " + bowler_name + " to " + me->name + " -- defends, " + fname1 + " stops cleanly. Dot ball."));
            }
        }

        if (st->target > 0 && st->score.load() >= st->target) {
            log_event(st, fmt("MATCH", "TARGET CHASED! Score: " + to_string(st->score.load()) + "/" + to_string(st->wickets.load())));
            st->innings_over.store(true);
            ge.score_after   = st->score.load();
            ge.wickets_after = st->wickets.load();
            pthread_mutex_lock(&st->gantt_mutex);
            st->gantt_log.push_back(ge);
            pthread_mutex_unlock(&st->gantt_mutex);
            
            log_event(st, fmt("SYNOPSIS", "Over " + over_str + " | " + ge.bowler + " to " + ge.batsman + " | Event: " + ge.event + " | Score: " + to_string(ge.score_after) + "/" + to_string(ge.wickets_after)));

            st->ball_hit_sem.post();
            st->crease_semaphore.post();
            return NULL;
        }

        ge.score_after   = st->score.load();
        ge.wickets_after = st->wickets.load();
        pthread_mutex_lock(&st->gantt_mutex);
        st->gantt_log.push_back(ge);
        pthread_mutex_unlock(&st->gantt_mutex);
        
        log_event(st, fmt("SYNOPSIS", "Over " + over_str + " | " + ge.bowler + " to " + ge.batsman + " | Event: " + ge.event + " | Score: " + to_string(ge.score_after) + "/" + to_string(ge.wickets_after)));

        st->ball_hit_sem.post();
    }
    st->crease_semaphore.post();
    return NULL;
}

void* bowler_thread(void* arg) {
    BowlerArg* ba = (BowlerArg*)arg;
    InningsState* st = ba->st;
    Player* me = ba->me;

    while (!st->innings_over.load()) {
        pthread_mutex_lock(&st->scheduler_mutex);
        while (st->active_bowler_id != me->id && !st->innings_over.load()) {
            pthread_cond_wait(&st->bowler_turn_cond, &st->scheduler_mutex);
        }
        pthread_mutex_unlock(&st->scheduler_mutex);

        if (st->innings_over.load()) break;

        int over = st->current_over.load();
        int over_balls = 0;   

        while (over_balls < BALLS_PER_OVER) {
            if (st->wickets.load() >= MAX_WICKETS) break;
            if (st->innings_over.load()) break;
            if (st->balls_bowled.load() >= MAX_OVERS * BALLS_PER_OVER) break;

            pthread_mutex_lock(&st->delivery_mutex);
            st->current_bowler_name = me->name;
            st->current_ball = over_balls + 1;
            pthread_mutex_unlock(&st->delivery_mutex);

            st->catch_taken.store(false);

            st->ball_bowled_sem.post();
            st->ball_hit_sem.wait();

            if (st->last_ball_legal.load()) {
                over_balls++;
                st->balls_bowled.fetch_add(1);
                me->balls_bowled++;
            }
            
            // FIX: Process stats BEFORE checking the early break
            pthread_mutex_lock(&st->gantt_mutex);
            if (!st->gantt_log.empty()) {
                const GanttEntry& last = st->gantt_log.back();
                if (!last.wide && !last.no_ball) {
                    me->runs_conceded += last.runs_scored;
                    // FIX: Bowlers are NOT credited with Run Outs in cricket!
                    if (last.event == "WICKET") me->wickets_taken++;
                }
                me->runs_conceded += st->bowler_extra_runs[me->id - 1];
                st->bowler_extra_runs[me->id - 1] = 0;
            }
            pthread_mutex_unlock(&st->gantt_mutex);
            
            if (st->innings_over.load()) break;

            while (st->live_bat_count.load() < 11 && st->live_bat_count.load() < st->wickets.load() + 2) {
                pthread_mutex_lock(&st->queue_mutex);
                if (!st->batting_queue.empty()) {
                    Player* next = st->batting_queue.top(); st->batting_queue.pop();
                    int bat_idx = st->live_bat_count.load();
                    st->bat_args_ptr[bat_idx] = {st, next, st->current_bowling_team};
                    pthread_create(&st->bat_threads[bat_idx], NULL, batsman_thread, &st->bat_args_ptr[bat_idx]);
                    st->live_bat_count.fetch_add(1);
                }
                pthread_mutex_unlock(&st->queue_mutex);
            }
            usleep(10000);
        }

        pthread_mutex_lock(&st->scheduler_mutex);
        st->active_bowler_id = -1;
        pthread_mutex_unlock(&st->scheduler_mutex);

        st->over_done_sem.post();
    }
    return NULL;
}

void print_scorecard(Player* batters, Player* bowlers, int score, int wkts, int total_balls, const string& bat_team, const string& bowl_team, int extras, int run_outs) {
    int overs = total_balls / 6;
    int balls = total_balls % 6;
    int sum_bat_runs = 0;
    int sum_bowl_runs = 0;
    int sum_bowl_wkts = 0;
    
    cout << "\n========================================================================\n";
    cout << "  BATTING SCORECARD -- " << left << setw(44) << bat_team << "\n";
    cout << "========================================================================\n";
    cout << "  Total: " << score << "/" << wkts << "  (" << overs << "." << balls << " overs)\n";
    cout << "========================================================================\n";
    cout << "  Player         Runs   Balls   4s      6s      Dismissal\n";
    cout << "========================================================================\n";
    for (int i = 0; i < 11; i++) {
        if (batters[i].has_batted) {
            sum_bat_runs += batters[i].runs;
            cout << "  " << left << setw(14) << batters[i].name
                 << setw(7)  << batters[i].runs
                 << setw(8)  << batters[i].balls_faced
                 << setw(8)  << batters[i].fours
                 << setw(8)  << batters[i].sixes
                 << left << setw(16) << (batters[i].is_out ? batters[i].dismissal : "not out") << "\n";
        }
    }
    cout << "========================================================================\n";
    
    cout << "  Extras: " << extras << "  |  (Sum of Batsmen + Extras = " << sum_bat_runs + extras << " -> " << ((sum_bat_runs + extras == score) ? "BALANCED" : "ERROR") << ")\n";
    
    cout << "========================================================================\n";
    cout << "  BOWLING -- " << left << setw(54) << bowl_team << "\n";
    cout << "========================================================================\n";
    cout << "  Bowler          Overs   Runs          Wickets\n";
    cout << "========================================================================\n";
    for (int i = 0; i < 11; i++) {
        if (bowlers[i].balls_bowled > 0) {
            sum_bowl_runs += bowlers[i].runs_conceded;
            sum_bowl_wkts += bowlers[i].wickets_taken;
            string ov_str = to_string(bowlers[i].balls_bowled / 6) + "." + to_string(bowlers[i].balls_bowled % 6);
            cout << "  " << left << setw(15) << bowlers[i].name
                 << setw(8)  << ov_str
                 << setw(14) << bowlers[i].runs_conceded
                 << setw(18) << bowlers[i].wickets_taken << "\n";
        }
    }
    cout << "========================================================================\n";
    
    cout << "  Run Outs (Not credited to bowlers): " << run_outs << "\n";
    cout << "  Total Bowler Runs Conceded: " << sum_bowl_runs << "  |  (" << ((sum_bowl_runs == score) ? "BALANCED" : "ERROR") << ")\n";
    cout << "  Total Bowler Wkts + Run Outs: " << sum_bowl_wkts + run_outs << "  |  (" << ((sum_bowl_wkts + run_outs == wkts) ? "BALANCED" : "ERROR") << ")\n";
    cout << "========================================================================\n";
}

void print_gantt(const vector<GanttEntry>& gantt) {
    cout << "\n=============================================================================\n";
    cout << "                 GANTT CHART -- BALL-BY-BALL LOG\n";
    cout << "=============================================================================\n";
    cout << "  Ball   Over  Ball#  Bowler       Batsman      Event    Score    Wickets\n";
    cout << "=============================================================================\n";
    for (const auto& g : gantt) {
        string ball_str = (g.wide || g.no_ball) ? " E " : to_string(g.ball);
        cout << "  " << setw(4) << g.absolute_ball
             << "   " << setw(4) << g.over
             << "   " << setw(3) << ball_str
             << "   " << left << setw(10) << g.bowler
             << "  "  << left << setw(10) << g.batsman
             << "  "  << left << setw(8)  << g.event
             << "  "  << setw(5) << g.score_after
             << "    " << setw(7) << g.wickets_after << "\n";
    }
    cout << "=============================================================================\n";
}

int play_innings(Player* batting_team, Player* bowling_team, const string& bat_name, const string& bowl_name, int innings_num, int target) {
    InningsState st;
    st.target = target;
    st.current_bowling_team = bowling_team;

    BatsmanArg b_args[11];
    st.bat_args_ptr = b_args;

    for (int i = 0; i < 11; i++) {
        batting_team[i].runs = batting_team[i].balls_faced = 0;
        batting_team[i].fours = batting_team[i].sixes = 0;
        batting_team[i].is_out = false;
        batting_team[i].has_batted = false;
        batting_team[i].dismissal = "";
    }
    setup_field(&st, g_pitch);
    cout << "\n==================================================================\n";
    if (innings_num == 1) cout << "  INNINGS 1  --  " << left << setw(50) << bat_name << "\n";
    else cout << "  INNINGS 2  --  " << left << setw(50) << bat_name << "\n  TARGET: " << left << setw(56) << target << "\n";
    cout << "==================================================================\n\n";

    for (int i = 0; i < 11; i++) st.batting_queue.push(&batting_team[i]);

    pthread_t fielder_threads[MAX_FIELDERS];
    FielderArg f_args[MAX_FIELDERS];
    for (int i = 0; i < MAX_FIELDERS; i++) {
        f_args[i] = {&st, i + 1};
        pthread_create(&fielder_threads[i], NULL, fielder_behavior, &f_args[i]);
    }

    pthread_t bowler_threads[6];
    BowlerArg bow_args[6];
    int rr_pool[] = {5, 6, 7, 8, 9, 10};
    for (int i = 0; i < 6; i++) {
        bow_args[i] = {&st, &bowling_team[rr_pool[i]]};
        pthread_create(&bowler_threads[i], NULL, bowler_thread, &bow_args[i]);
    }

    pthread_mutex_lock(&st.queue_mutex);
    for (int i = 0; i < 2 && !st.batting_queue.empty(); i++) {
        Player* p = st.batting_queue.top(); st.batting_queue.pop();
        int bat_idx = st.live_bat_count.load();
        st.bat_args_ptr[bat_idx] = {&st, p, bowling_team};
        pthread_create(&st.bat_threads[bat_idx], NULL, batsman_thread, &st.bat_args_ptr[bat_idx]);
        st.live_bat_count.fetch_add(1);
    }
    pthread_mutex_unlock(&st.queue_mutex);

    int rr_idx = 0;
    int overs_bowled_arr[11] = {0};
    int last_bowler_idx = -1;
        // Order 0: rr_pool[4], rr_pool[5], rr_pool[4], rr_pool[5]
    // Order 1: rr_pool[5], rr_pool[4], rr_pool[5], rr_pool[4]
    int death_order = rng() % 2;

    for (int over = 0; over < MAX_OVERS; over++) {
        if (st.wickets.load() >= MAX_WICKETS) break;
        if (st.innings_over.load()) break;

        int b_idx = -1;
        bool is_death_over = (over >= 16); // Last 4 overs (Overs 17, 18, 19, 20)

        if (is_death_over) {
            // Priority Scheduling for Death Over Specialists
            int over_in_death = over - 16; // 0, 1, 2, or 3
            if (death_order == 0) {
                b_idx = rr_pool[4 + (over_in_death % 2)]; // 4, 5, 4, 5
            } else {
                b_idx = rr_pool[5 - (over_in_death % 2)]; // 5, 4, 5, 4
            }
            
            // Fallback just in case they already bowled 4 overs
            if (b_idx == last_bowler_idx || overs_bowled_arr[b_idx] >= 4) {
                for (int i = 4; i <= 5; i++) {
                    if (rr_pool[i] != last_bowler_idx && overs_bowled_arr[rr_pool[i]] < 4) {
                        b_idx = rr_pool[i];
                        break;
                    }
                }
            }
        } else {
            // Round Robin for normal overs
            for (int i = 0; i < 6; i++) {
                int candidate = rr_pool[(rr_idx + i) % 6];
                if (candidate != last_bowler_idx && overs_bowled_arr[candidate] < 4) {
                    b_idx = candidate;
                    rr_idx = (rr_idx + i + 1) % 6;
                    break;
                }
            }
        }

        if (b_idx == -1) {
            for (int i = 0; i < 6; i++) {
                int candidate = rr_pool[i];
                if (overs_bowled_arr[candidate] < 4) {
                    b_idx = candidate;
                    break;
                }
            }
        }

        overs_bowled_arr[b_idx]++;
        last_bowler_idx = b_idx;
        Player& bowler = bowling_team[b_idx];

        cout << "\n----------------------------------------------------------------\n";
        if (is_death_over) {
            cout << "[" << get_timestamp() << "]  [SCHEDULER] MATCH INTENSITY: HIGH\n";
            cout << "[" << get_timestamp() << "]  [PRIORITY] Death Over Specialist: " << left << setw(18) << bowler.name << " given CPU Priority!\n";
        } else {
            cout << "[" << get_timestamp() << "]  [SCHEDULER] Over " << setw(2) << over + 1 << " assigned to Bowler Thread: " << left << setw(18) << bowler.name << "\n";
        }
        cout << "----------------------------------------------------------------\n";

        st.current_over.store(over);

        pthread_mutex_lock(&st.scheduler_mutex);
        st.active_bowler_id = bowler.id;
        pthread_cond_broadcast(&st.bowler_turn_cond);
        pthread_mutex_unlock(&st.scheduler_mutex);

        st.over_done_sem.wait();
    }

    st.innings_over.store(true);
    pthread_cond_broadcast(&st.bowler_turn_cond);
    pthread_cond_broadcast(&st.ball_hit_cond);

    for (int i = 0; i < 8; i++) {
        st.ball_bowled_sem.post();
        st.ball_hit_sem.post();
        st.crease_semaphore.post();
    }

    for (int i = 0; i < st.live_bat_count.load(); i++) pthread_join(st.bat_threads[i], NULL);
    for (int i = 0; i < 6; i++) pthread_join(bowler_threads[i], NULL);
    for (int i = 0; i < MAX_FIELDERS; i++) pthread_join(fielder_threads[i], NULL);

    int final_score = st.score.load();
    int final_wkts  = st.wickets.load();
    int final_balls = st.balls_bowled.load();

    print_scorecard(batting_team, bowling_team, final_score, final_wkts, final_balls, bat_name, bowl_name, st.extras.load(), st.run_outs.load());
    print_gantt(st.gantt_log);

    return final_score;
}

int main() {
    build_team(teamA, "A", "Team-A");
    build_team(teamB, "B", "Team-B");

    int pitch_roll = rng() % 3;
    g_pitch = (PitchCondition)pitch_roll;

    bool teamA_wins_toss = (rng() % 2 == 0);
    string toss_winner = teamA_wins_toss ? "Team-A" : "Team-B";
    bool winner_bats;

    if (g_pitch == BATTING_FRIENDLY) winner_bats = true;
    else if (g_pitch == BOWLING_FRIENDLY) winner_bats = false;
    else winner_bats = (rng() % 2 == 0);

    cout << "\n--------------------------------------------------------------\n";
    cout << "                               TOSS                               \n";
    cout << "--------------------------------------------------------------\n";
    cout << "  Pitch Condition : " << left << setw(41) << pitch_name(g_pitch) << "\n";
    cout << "  Toss won by     : " << left << setw(41) << toss_winner << "\n";
    cout << "  Decision        : " << left << setw(41) << (winner_bats ? "Elected to BAT first" : "Elected to BOWL first") << "\n";
    cout << "--------------------------------------------------------------\n";

    bool teamA_bats_first = (teamA_wins_toss == winner_bats);

    Player* bat1    = teamA_bats_first ? teamA : teamB;
    Player* bowl1   = teamA_bats_first ? teamB : teamA;
    string bat1_name  = teamA_bats_first ? "Team-A" : "Team-B";
    string bowl1_name = teamA_bats_first ? "Team-B" : "Team-A";

    int score1 = play_innings(bat1, bowl1, bat1_name, bowl1_name, 1, 0);
    int target = score1 + 1;

    Player* bat2    = teamA_bats_first ? teamB : teamA;
    Player* bowl2   = teamA_bats_first ? teamA : teamB;
    string bat2_name  = teamA_bats_first ? "Team-B" : "Team-A";
    string bowl2_name = teamA_bats_first ? "Team-A" : "Team-B";

    int score2 = play_innings(bat2, bowl2, bat2_name, bowl2_name, 2, target);

    cout << "\n==================================================================\n";
    cout << "                       MATCH RESULT                               \n";
    cout << "==================================================================\n";
    cout << "  " << left << setw(64) << (bat1_name + " (1st innings) : " + to_string(score1)) << "\n";
    cout << "  " << left << setw(64) << (bat2_name + " (2nd innings) : " + to_string(score2)) << "\n";
    cout << "==================================================================\n";
    string result;
    if (score2 >= target) result = bat2_name + " WIN by chasing the target!";
    else if (score2 == score1) result = "MATCH TIED!";
    else result = bat1_name + " WIN by defending the total!";
    cout << "  " << left << setw(64) << result << "\n";
    cout << "==================================================================\n\n";

    return 0;
}