/*
    CSCE 313 PA1 - Full Client Implementation

    Implements:
    - Start server as child (fork + execvp), passing -m to server
    - Single data point:   ./client -p <id> -t <time> -e <1|2>
      -> prints EXACT phrase: "For person <p>, at time <t>, the value of ecg <e> is <v>"
    - First 1000 points:   ./client -p <id>                  -> received/x1.csv
      -> time like BIMDC ("0", "0.004", ...), ECGs with up to 3 decimals (trimmed trailing zeros)
    - File transfer:       ./client -f <filename> [-m N]     -> received/<filename> (binary, chunked)
    - New channel:         add -c to use NEWCHANNEL_MSG
    - Clean shutdown: QUIT every open channel, waitpid on server
*/

#include <iostream>
#include <fstream>
#include <iomanip>
#include <vector>
#include <string>
#include <cstring>
#include <cerrno>
#include <chrono>
#include <algorithm>
#include <sstream>
#include <cmath>

#include <unistd.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <sys/stat.h>
#include <fcntl.h>

#include "common.h"
#include "FIFORequestChannel.h"

using namespace std;

static const string CONTROL = "control";

struct Options {
    bool want_point = false;        // -p with -t/-e
    bool want_first1000 = false;    // -p alone
    bool want_file = false;         // -f <file>
    bool want_new_channel = false;  // -c

    int patient = 0;
    double time_s = 0.0;
    int ecg = 1;
    string filename;

    int buffercap = MAX_MESSAGE;    // default 256 unless -m provided
};

[[noreturn]] void die(const string& msg) {
    perror(msg.c_str());
    exit(1);
}

void ensure_dir(const string& d) {
    if (mkdir(d.c_str(), 0775) < 0 && errno != EEXIST) die("mkdir failed");
}

pid_t start_server_child(int buffercap) {
    // ./server [-m N]
    vector<string> args;
    args.push_back("./server");
    if (buffercap != MAX_MESSAGE) {
        args.push_back("-m");
        args.push_back(to_string(buffercap));
    }
    vector<char*> argv;
    for (auto& s : args) argv.push_back(const_cast<char*>(s.c_str()));
    argv.push_back(nullptr);

    pid_t pid = fork();
    if (pid < 0) die("fork failed");
    if (pid == 0) {
        if (execvp(argv[0], argv.data()) < 0) { perror("execvp server failed"); _exit(1); }
    }
    usleep(100 * 1000);  // let server create FIFOs
    return pid;
}

void send_quit(FIFORequestChannel& ch) {
    MESSAGE_TYPE q = QUIT_MSG;
    ch.cwrite(&q, sizeof(q));
}

unique_ptr<FIFORequestChannel> create_new_channel(FIFORequestChannel& control) {
    MESSAGE_TYPE m = NEWCHANNEL_MSG;
    control.cwrite(&m, sizeof(m));
    char namebuf[256] = {0};
    int n = control.cread(namebuf, sizeof(namebuf));
    if (n <= 0) die("failed to read new channel name");
    return make_unique<FIFORequestChannel>(string(namebuf), FIFORequestChannel::CLIENT_SIDE);
}

// ---------- requests ----------
double request_one_ecg(FIFORequestChannel& ch, int patient, double t, int ecgno) {
    datamsg d(patient, t, ecgno);
    ch.cwrite(&d, sizeof(d));
    double val = 0;
    int n = ch.cread(&val, sizeof(val));
    if (n != sizeof(val)) die("bad ECG read");
    return val;
}

// ---- helpers to match BIMDC formatting ----
static inline std::string rstrip_zeros_3dp(double x) {
    std::ostringstream os;
    os.setf(std::ios::fixed);
    os << std::setprecision(3) << x;          // "0.680", "0.635", "-1.280"
    std::string s = os.str();
    if (auto pos = s.find('.'); pos != std::string::npos) {
        while (!s.empty() && s.back() == '0') s.pop_back(); // "0.680" -> "0.68"
        if (!s.empty() && s.back() == '.') s.pop_back();    // "1." -> "1"
    }
    if (s == "-0") s = "0";
    return s;
}

static inline std::string fmt_time_like_bimdc(double t) {
    // Print with up to 3 decimals, trimmed (so 0.020 -> "0.02", 0.004 -> "0.004", 0 -> "0")
    std::ostringstream os;
    os.setf(std::ios::fixed);
    os << std::setprecision(3) << t;
    std::string s = os.str();
    if (auto pos = s.find('.'); pos != std::string::npos) {
        while (!s.empty() && s.back() == '0') s.pop_back();
        if (!s.empty() && s.back() == '.') s.pop_back();
    }
    if (s == "-0") s = "0";
    return s;
}


void write_first_1000(FIFORequestChannel& ch, int patient) {
    ensure_dir("received");
    std::ofstream out("received/x1.csv", std::ios::out | std::ios::trunc);
    if (!out) die("open received/x1.csv failed");

    for (int i = 0; i < 1000; ++i) {
        double t  = i * 0.004;                      // 4ms steps
        double v1 = request_one_ecg(ch, patient, t, 1);
        double v2 = request_one_ecg(ch, patient, t, 2);

        // BIMDC style: time as "0" or "0.004"; values with up to 3 dp (trimmed), no spaces
        out << fmt_time_like_bimdc(t) << ","
            << rstrip_zeros_3dp(v1)  << ","
            << rstrip_zeros_3dp(v2)  << "\n";
    }
    out.close();
    std::cout << "Wrote first 1000 points to received/x1.csv\n";
}

// Compose (filemsg + '\0'-terminated filename) and write in ONE write
__int64_t request_file_size(FIFORequestChannel& ch, const string& fname) {
    filemsg fm(0, 0);
    int pkt = sizeof(filemsg) + static_cast<int>(fname.size()) + 1;
    vector<char> buf(pkt);
    memcpy(buf.data(), &fm, sizeof(filemsg));
    strcpy(buf.data() + sizeof(filemsg), fname.c_str());
    ch.cwrite(buf.data(), pkt);

    __int64_t sz = 0;
    int n = ch.cread(&sz, sizeof(sz));
    if (n != sizeof(sz)) die("failed to read file size");
    return sz;
}

void request_file_chunk(FIFORequestChannel& ch, __int64_t offset, int len,
                        const string& fname, char* out) {
    filemsg fm(offset, len);
    int pkt = sizeof(filemsg) + static_cast<int>(fname.size()) + 1;
    vector<char> buf(pkt);
    memcpy(buf.data(), &fm, sizeof(filemsg));
    strcpy(buf.data() + sizeof(filemsg), fname.c_str());
    ch.cwrite(buf.data(), pkt);

    int got = ch.cread(out, len);
    if (got != len) die("short read on file chunk");
}

void download_file(FIFORequestChannel& ch, const string& fname, int buffercap) {
    ensure_dir("received");

    __int64_t sz = request_file_size(ch, fname);
    string outpath = "received/" + fname;

    int fd = ::open(outpath.c_str(), O_CREAT | O_TRUNC | O_RDWR, 0644);
    if (fd < 0) die("open output failed");

    vector<char> chunk(buffercap);
    __int64_t off = 0;

    auto t0 = std::chrono::high_resolution_clock::now();

    while (off < sz) {
        int this_len = static_cast<int>(min<__int64_t>(buffercap, sz - off));
        request_file_chunk(ch, off, this_len, fname, chunk.data());
        if (lseek(fd, off, SEEK_SET) < 0) die("lseek failed");
        ssize_t w = ::write(fd, chunk.data(), this_len);
        if (w != this_len) die("write failed");
        off += this_len;
    }
    ::close(fd);

    auto t1 = std::chrono::high_resolution_clock::now();
    double ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
    cout << fixed << setprecision(2)
         << "File '" << fname << "' (" << sz << " bytes) transferred in "
         << ms << " ms\n";
}

// ---------- CLI parsing ----------
struct FlagSeen { bool p=false, t=false, e=false, f=false, m=false, c=false; };

Options parse_args(int argc, char** argv, FlagSeen& seen) {
    Options o;
    int opt;
    while ((opt = getopt(argc, argv, "p:t:e:f:m:c")) != -1) {
        switch (opt) {
            case 'p': o.patient = stoi(optarg);  seen.p = true; break;
            case 't': o.time_s  = stod(optarg);  seen.t = true; break;
            case 'e': o.ecg     = stoi(optarg);  seen.e = true; break;
            case 'f': o.filename = optarg;       o.want_file = true; seen.f = true; break;
            case 'm': o.buffercap = stoi(optarg); seen.m = true; break;
            case 'c': o.want_new_channel = true;  seen.c = true; break;
            default:
                cerr << "Usage:\n"
                     << "  ./client -p <id> -t <time> -e <1|2>\n"
                     << "  ./client -p <id>\n"
                     << "  ./client -f <filename> [-m N]\n"
                     << "  add -c to use a new channel\n";
                exit(1);
        }
    }

    if (!o.want_file && seen.p) {
        if (seen.t || seen.e) o.want_point = true;
        else                  o.want_first1000 = true;
    }
    return o;
}

int main(int argc, char* argv[]) {
    ios::sync_with_stdio(false);

    FlagSeen seen{};
    Options opt = parse_args(argc, argv, seen);

    // 1) Start server as child; pass -m if provided
    pid_t srv = start_server_child(opt.buffercap);

    // 2) Open control channel
    FIFORequestChannel control(CONTROL, FIFORequestChannel::CLIENT_SIDE);

    // 3) Maybe create a new channel and use it for the actual work
    unique_ptr<FIFORequestChannel> newch;
    FIFORequestChannel* active = &control;
    if (opt.want_new_channel) {
        newch = create_new_channel(control);
        active = newch.get();
    }

    // 4) Do the requested action
    if (opt.want_file) {
        if (opt.filename.empty()) {
            cerr << "Missing -f <filename>\n";
        } else {
            download_file(*active, opt.filename, opt.buffercap);
        }
    } else if (opt.want_first1000) {
        if (opt.patient <= 0) {
            cerr << "Use: ./client -p <id>\n";
        } else {
            write_first_1000(*active, opt.patient);
        }
    } else if (opt.want_point) {
        if (opt.patient <= 0) {
            cerr << "Use: ./client -p <id> -t <time> -e <1|2>\n";
        } else {
            double v = request_one_ecg(*active, opt.patient, opt.time_s, opt.ecg);
            // EXACT phrase the grader looks for:
            cout << std::fixed
                 << "For person " << opt.patient
                 << ", at time "   << std::setprecision(3) << opt.time_s
                 << ", the value of ecg " << opt.ecg
                 << " is " << std::setprecision(2) << v
                 << std::endl;
        }
    } else {
        cerr << "Usage:\n"
             << "  ./client -p <id> -t <time> -e <1|2>\n"
             << "  ./client -p <id>\n"
             << "  ./client -f <filename> [-m N]\n"
             << "  add -c to use a new channel\n";
    }

    // 5) Clean shutdown: QUIT on any new channel first, then control
    if (newch) send_quit(*newch);
    send_quit(control);

    // 6) Wait for server to exit
    int status = 0;
    waitpid(srv, &status, 0);

    return 0;
}
