// idm_engine.cpp - the download workers of the PDC Download Manager, written
// with POSIX threads (pthread).
//
// The Python application (downloader/manager.py) starts this program as a
// child process and talks to it over stdin/stdout (see PROTOCOL below).
//
//   * main thread      : parses arguments, calls pthread_create() once per chunk,
//                        reads commands from stdin, prints progress, then
//                        pthread_join()s every worker.
//   * worker pthreads  : exactly ONE per chunk (4 for a normal download).  Each
//                        worker opens its own TCP socket, sends
//                        "GET ... Range: bytes=a-b" and streams the reply into
//                        its own part file.  Pause / retry / cancel logic lives here.
//
// Synchronisation: pthread_mutex_t + pthread_cond_t (pause gate, interruptible
// back-off sleep), std::atomic counters (progress), one mutex per chunk that
// guards its socket descriptor so cancel can shutdown() it safely.
//
// PROTOCOL
//   python -> engine (stdin, one command per line):  PAUSE | RESUME | CANCEL
//   engine -> python (stdout, one event per line):
//       READY <pid> <number_of_worker_pthreads>
//       LOG <chunk_index|-1> <text>
//       P <chunk_index> <bytes_downloaded> <state>      state: W D P R F E S
//       END ok | END cancelled | END error <message>
//
// Build:  make            (HTTP)      make TLS=1   (HTTP + HTTPS via OpenSSL)

#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <string>
#include <vector>

#ifdef USE_OPENSSL
#include <openssl/err.h>
#include <openssl/ssl.h>
static SSL_CTX *g_ssl_ctx = nullptr;
static const bool kTlsAvailable = true;
#else
static const bool kTlsAvailable = false;
#endif

static const char *kVersion = "idm_engine 1.0 (POSIX threads / pthread)";
static const size_t kBuffer = 64 * 1024;
static const int kMaxChunks = 8;
static const int kMaxRedirects = 5;

// --------------------------------------------------------------------------
// Shared state
// --------------------------------------------------------------------------
struct Chunk {
  int idx = 0;
  long long start = 0, end = -1;          // inclusive range, end = -1 -> unknown
  std::string path;                       // part file written ONLY by this chunk's thread
  std::atomic<long long> downloaded{0};
  std::atomic<char> state{'W'};           // W D P R F E S
  pthread_t tid;
  pthread_mutex_t fd_mu;                  // guards fd
  int fd = -1;                            // live socket (so cancel can shutdown() it)
  long long length() const { return end < 0 ? -1 : end - start + 1; }
};

static struct {
  std::string url;
  int timeout = 15;
  int retries = 5;
  bool range = true;
} g_cfg;

static std::vector<Chunk *> g_chunks;
static pthread_mutex_t g_mu = PTHREAD_MUTEX_INITIALIZER;   // guards cond + g_fail_msg
static pthread_cond_t g_cv = PTHREAD_COND_INITIALIZER;     // pause gate / backoff sleep
static pthread_mutex_t g_out_mu = PTHREAD_MUTEX_INITIALIZER;  // serialises stdout lines
static std::atomic<bool> g_paused{false};
static std::atomic<bool> g_stop{false};
static std::atomic<bool> g_cancelled{false};
static std::atomic<int> g_finished{0};
static std::string g_fail_msg;

struct Err {
  std::string msg;
  bool retriable = true;
};

// --------------------------------------------------------------------------
// Output helpers (thread-safe)
// --------------------------------------------------------------------------
static void emit(const char *fmt, ...) {
  char buf[1200];
  va_list ap;
  va_start(ap, fmt);
  vsnprintf(buf, sizeof buf, fmt, ap);
  va_end(ap);
  for (char *p = buf; *p; ++p)
    if (*p == '\n' || *p == '\r') *p = ' ';
  pthread_mutex_lock(&g_out_mu);
  fputs(buf, stdout);
  fputc('\n', stdout);
  fflush(stdout);
  pthread_mutex_unlock(&g_out_mu);
}

static void wlog(int idx, const char *fmt, ...) {
  char msg[900];
  va_list ap;
  va_start(ap, fmt);
  vsnprintf(msg, sizeof msg, fmt, ap);
  va_end(ap);
  emit("LOG %d %s", idx, msg);
}

static std::string human(long long n) {
  char b[64];
  if (n < 0) return "unknown";
  double v = (double)n;
  const char *u[] = {"B", "KB", "MB", "GB", "TB"};
  int i = 0;
  while (v >= 1024 && i < 4) { v /= 1024; ++i; }
  if (i == 0) snprintf(b, sizeof b, "%lld B", n);
  else snprintf(b, sizeof b, "%.2f %s", v, u[i]);
  return b;
}

static std::string status_text(int s, const char *extra = nullptr) {
  const char *hint = nullptr;
  switch (s) {
    case 400: hint = "Bad request"; break;
    case 401: hint = "Authentication required"; break;
    case 403: hint = "Access forbidden"; break;
    case 404: hint = "File not found"; break;
    case 410: hint = "File is gone"; break;
    case 429: hint = "Too many requests"; break;
  }
  std::string t = "Server returned HTTP " + std::to_string(s);
  if (hint) t += std::string(" (") + hint + ")";
  else if (extra) t += std::string(" (") + extra + ")";
  return t;
}

// --------------------------------------------------------------------------
// Stop / pause / abort plumbing
// --------------------------------------------------------------------------
static void abort_connections() {
  for (size_t i = 0; i < g_chunks.size(); ++i) {
    Chunk *c = g_chunks[i];
    pthread_mutex_lock(&c->fd_mu);
    if (c->fd >= 0) shutdown(c->fd, SHUT_RDWR);   // wakes a thread blocked in recv()
    pthread_mutex_unlock(&c->fd_mu);
  }
}

static void request_stop() {
  g_stop = true;
  pthread_mutex_lock(&g_mu);
  pthread_cond_broadcast(&g_cv);
  pthread_mutex_unlock(&g_mu);
  abort_connections();
}

static void fail(const std::string &msg) {
  pthread_mutex_lock(&g_mu);
  if (g_fail_msg.empty()) g_fail_msg = msg;
  pthread_mutex_unlock(&g_mu);
  request_stop();
}

// Blocks while paused.  Returns false if the task was stopped meanwhile.
static bool wait_while_paused(Chunk *c) {
  pthread_mutex_lock(&g_mu);
  if (g_paused && !g_stop) {
    c->state = 'P';
    while (g_paused && !g_stop) pthread_cond_wait(&g_cv, &g_mu);
    if (!g_stop) c->state = 'D';
  }
  pthread_mutex_unlock(&g_mu);
  return !g_stop;
}

// Interruptible sleep (used for retry back-off).
static void sleep_interruptible(double seconds) {
  struct timespec dl;
  clock_gettime(CLOCK_REALTIME, &dl);
  long long ns = (long long)(seconds * 1e9) + dl.tv_nsec;
  dl.tv_sec += ns / 1000000000LL;
  dl.tv_nsec = ns % 1000000000LL;
  pthread_mutex_lock(&g_mu);
  while (!g_stop) {
    if (pthread_cond_timedwait(&g_cv, &g_mu, &dl) != 0) break;   // timeout
  }
  pthread_mutex_unlock(&g_mu);
}

// --------------------------------------------------------------------------
// URL + socket + (optional TLS) connection
// --------------------------------------------------------------------------
struct Url {
  bool https = false;
  std::string host, port, target, authority, scheme;
};

static bool parse_url(const std::string &u, Url &out) {
  size_t p = u.find("://");
  if (p == std::string::npos) return false;
  out.scheme = u.substr(0, p);
  for (size_t i = 0; i < out.scheme.size(); ++i) out.scheme[i] = (char)tolower(out.scheme[i]);
  if (out.scheme != "http" && out.scheme != "https") return false;
  out.https = out.scheme == "https";
  std::string rest = u.substr(p + 3);
  size_t hash = rest.find('#');
  if (hash != std::string::npos) rest.erase(hash);
  size_t slash = rest.find_first_of("/?");
  std::string auth = slash == std::string::npos ? rest : rest.substr(0, slash);
  out.target = slash == std::string::npos ? "/" : rest.substr(slash);
  if (out.target[0] == '?') out.target = "/" + out.target;
  size_t at = auth.rfind('@');
  if (at != std::string::npos) auth.erase(0, at + 1);
  out.authority = auth;
  std::string host = auth, port;
  if (!auth.empty() && auth[0] == '[') {                    // [IPv6]:port
    size_t rb = auth.find(']');
    if (rb == std::string::npos) return false;
    host = auth.substr(1, rb - 1);
    if (rb + 1 < auth.size() && auth[rb + 1] == ':') port = auth.substr(rb + 2);
  } else {
    size_t colon = auth.rfind(':');
    if (colon != std::string::npos) { host = auth.substr(0, colon); port = auth.substr(colon + 1); }
  }
  if (host.empty()) return false;
  out.host = host;
  out.port = port.empty() ? (out.https ? "443" : "80") : port;
  return true;
}

static std::string resolve_location(const Url &base, const std::string &loc) {
  if (loc.compare(0, 7, "http://") == 0 || loc.compare(0, 8, "https://") == 0) return loc;
  if (loc.compare(0, 2, "//") == 0) return base.scheme + ":" + loc;
  if (!loc.empty() && loc[0] == '/') return base.scheme + "://" + base.authority + loc;
  std::string dir = base.target.substr(0, base.target.find('?'));
  dir = dir.substr(0, dir.rfind('/') + 1);
  return base.scheme + "://" + base.authority + dir + loc;
}

struct Conn {
  Chunk *c;
  int fd;
#ifdef USE_OPENSSL
  SSL *ssl;
  explicit Conn(Chunk *ch) : c(ch), fd(-1), ssl(nullptr) {}
#else
  explicit Conn(Chunk *ch) : c(ch), fd(-1) {}
#endif
  ~Conn() { close_conn(); }

  void attach(int newfd) {
    fd = newfd;
    pthread_mutex_lock(&c->fd_mu);
    c->fd = newfd;
    pthread_mutex_unlock(&c->fd_mu);
  }
  void close_conn() {
#ifdef USE_OPENSSL
    if (ssl) { SSL_free(ssl); ssl = nullptr; }
#endif
    if (fd >= 0) {
      pthread_mutex_lock(&c->fd_mu);
      c->fd = -1;                       // unregister BEFORE close(): no stale shutdown()
      pthread_mutex_unlock(&c->fd_mu);
      close(fd);
      fd = -1;
    }
  }
  // >0 bytes, 0 = EOF, -1 = error (errno set; EAGAIN = timeout)
  ssize_t read(void *b, size_t n) {
#ifdef USE_OPENSSL
    if (ssl) {
      int r = SSL_read(ssl, b, (int)n);
      if (r > 0) return r;
      int er = SSL_get_error(ssl, r);
      if (er == SSL_ERROR_ZERO_RETURN) return 0;
      if (er == SSL_ERROR_WANT_READ || er == SSL_ERROR_WANT_WRITE) { errno = EAGAIN; return -1; }
      if (er == SSL_ERROR_SYSCALL && r == 0) return 0;
      if (er != SSL_ERROR_SYSCALL) errno = EIO;
      return -1;
    }
#endif
    for (;;) {
      ssize_t r = ::recv(fd, b, n, 0);
      if (r < 0 && errno == EINTR) continue;
      return r;
    }
  }
  bool write_all(const char *b, size_t n) {
    while (n > 0) {
      ssize_t w;
#ifdef USE_OPENSSL
      if (ssl) w = SSL_write(ssl, b, (int)n);
      else
#endif
        w = ::send(fd, b, n, MSG_NOSIGNAL);
      if (w <= 0) {
        if (errno == EINTR) continue;
        return false;
      }
      b += w;
      n -= (size_t)w;
    }
    return true;
  }
};

static bool tcp_connect(Conn &conn, const std::string &host, const std::string &port, Err &e) {
  struct addrinfo hints;
  memset(&hints, 0, sizeof hints);
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;
  struct addrinfo *res = nullptr;
  if (getaddrinfo(host.c_str(), port.c_str(), &hints, &res) != 0) {
    e.msg = "Cannot resolve host name '" + host + "'. Check the URL and your internet connection.";
    e.retriable = true;
    return false;
  }
  int last_errno = 0;
  bool timed_out = false, ok = false;
  for (struct addrinfo *ai = res; ai && !ok && !g_stop; ai = ai->ai_next) {
    int fd = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
    if (fd < 0) { last_errno = errno; continue; }
    conn.attach(fd);
    fcntl(fd, F_SETFL, fcntl(fd, F_GETFL, 0) | O_NONBLOCK);
    int r = connect(fd, ai->ai_addr, ai->ai_addrlen);
    if (r == 0) {
      ok = true;
    } else if (errno == EINPROGRESS) {
      int waited = 0;
      while (waited < g_cfg.timeout * 1000 && !g_stop) {       // poll in 200 ms slices -> cancel stays responsive
        struct pollfd p = {fd, POLLOUT, 0};
        int pr = poll(&p, 1, 200);
        if (pr > 0) {
          int so = 0;
          socklen_t l = sizeof so;
          getsockopt(fd, SOL_SOCKET, SO_ERROR, &so, &l);
          if (so == 0) ok = true; else last_errno = so;
          break;
        }
        if (pr < 0 && errno != EINTR) { last_errno = errno; break; }
        waited += 200;
        if (waited >= g_cfg.timeout * 1000) timed_out = true;
      }
    } else {
      last_errno = errno;
    }
    if (ok) {
      fcntl(fd, F_SETFL, fcntl(fd, F_GETFL, 0) & ~O_NONBLOCK);
      struct timeval tv;
      tv.tv_sec = g_cfg.timeout;
      tv.tv_usec = 0;
      setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
      setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
    } else {
      conn.close_conn();
    }
  }
  freeaddrinfo(res);
  if (!ok) {
    if (last_errno == ECONNREFUSED) e.msg = "Connection refused by server '" + host + "'.";
    else if (timed_out) e.msg = "The connection timed out.";
    else if (g_stop) e.msg = "stopped";
    else e.msg = std::string("Network error: ") + strerror(last_errno ? last_errno : EHOSTUNREACH);
    e.retriable = true;
  }
  return ok;
}

#ifdef USE_OPENSSL
static bool tls_handshake(Conn &conn, const std::string &host, Err &e) {
  conn.ssl = SSL_new(g_ssl_ctx);
  if (!conn.ssl) { e.msg = "SSL/TLS error: cannot create session"; e.retriable = false; return false; }
  SSL_set_fd(conn.ssl, conn.fd);
  SSL_set_tlsext_host_name(conn.ssl, host.c_str());       // SNI
  SSL_set1_host(conn.ssl, host.c_str());                  // certificate must match the host name
  if (SSL_connect(conn.ssl) <= 0) {
    if (SSL_get_verify_result(conn.ssl) != X509_V_OK) {
      e.msg = "SSL certificate verification failed - the site is not trusted.";
      e.retriable = false;
    } else {
      e.msg = "SSL/TLS handshake failed.";
      e.retriable = true;
    }
    return false;
  }
  return true;
}
#endif

// --------------------------------------------------------------------------
// HTTP request / response
// --------------------------------------------------------------------------
struct Response {
  int status = 0;
  long long content_length = -1, cr_start = -1, cr_end = -1, cr_total = -1;
  std::string location, leftover;
  bool chunked = false;
};

static bool read_headers(Conn &conn, Response &r, Err &e) {
  std::string buf;
  char tmp[4096];
  size_t pos;
  while ((pos = buf.find("\r\n\r\n")) == std::string::npos) {
    if (buf.size() > 65536) {
      e.msg = "Invalid or interrupted HTTP response (headers too large).";
      e.retriable = false;
      return false;
    }
    ssize_t n = conn.read(tmp, sizeof tmp);
    if (n <= 0) {
      e.msg = (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) ? "The connection timed out."
                                                                      : "The server closed the connection before sending a response.";
      e.retriable = true;
      return false;
    }
    buf.append(tmp, (size_t)n);
  }
  r.leftover = buf.substr(pos + 4);
  std::string head = buf.substr(0, pos);
  size_t line_start = 0;
  bool first = true;
  while (line_start <= head.size()) {
    size_t eol = head.find("\r\n", line_start);
    std::string line = head.substr(line_start, eol == std::string::npos ? std::string::npos : eol - line_start);
    line_start = eol == std::string::npos ? head.size() + 1 : eol + 2;
    if (first) {
      first = false;
      int maj, min_, st;
      if (sscanf(line.c_str(), "HTTP/%d.%d %d", &maj, &min_, &st) != 3) {
        e.msg = "Invalid or interrupted HTTP response (bad status line).";
        e.retriable = false;
        return false;
      }
      r.status = st;
      continue;
    }
    size_t colon = line.find(':');
    if (colon == std::string::npos) continue;
    std::string name = line.substr(0, colon), val = line.substr(colon + 1);
    for (size_t i = 0; i < name.size(); ++i) name[i] = (char)tolower(name[i]);
    size_t b = val.find_first_not_of(" \t");
    val = b == std::string::npos ? "" : val.substr(b);
    if (name == "content-length") r.content_length = atoll(val.c_str());
    else if (name == "location") r.location = val;
    else if (name == "transfer-encoding" && val.find("chunked") != std::string::npos) r.chunked = true;
    else if (name == "content-range") {
      long long a = -1, z = -1, t = -1;
      int k = sscanf(val.c_str(), "bytes %lld-%lld/%lld", &a, &z, &t);
      if (k >= 2) { r.cr_start = a; r.cr_end = z; r.cr_total = k == 3 ? t : -1; }
    }
  }
  return true;
}

static bool open_stream(Conn &conn, std::string url, bool use_range, long long offset, long long end,
                        Response &rsp, Err &e) {
  for (int hop = 0; hop <= kMaxRedirects; ++hop) {
    Url u;
    if (!parse_url(url, u)) { e.msg = "Invalid URL: " + url; e.retriable = false; return false; }
    if (u.https && !kTlsAvailable) {
      e.msg = "This engine build has no HTTPS support. Rebuild it with TLS (sudo apt install libssl-dev && "
              "make -C native clean all TLS=1) or use an http:// URL.";
      e.retriable = false;
      return false;
    }
    conn.close_conn();
    if (!tcp_connect(conn, u.host, u.port, e)) return false;
#ifdef USE_OPENSSL
    if (u.https && !tls_handshake(conn, u.host, e)) return false;
#endif
    std::string host_hdr = u.host;
    if ((u.https && u.port != "443") || (!u.https && u.port != "80")) host_hdr += ":" + u.port;
    // HTTP/1.0 on purpose: servers must not use chunked transfer-encoding then,
    // so the body is exactly the bytes we asked for.
    std::string req = "GET " + u.target + " HTTP/1.0\r\nHost: " + host_hdr +
                      "\r\nUser-Agent: PDC-DownloadManager-Native/1.0\r\nAccept: */*"
                      "\r\nAccept-Encoding: identity\r\nConnection: close\r\n";
    if (use_range) {
      req += "Range: bytes=" + std::to_string(offset) + "-" + (end >= 0 ? std::to_string(end) : "") + "\r\n";
    }
    req += "\r\n";
    if (!conn.write_all(req.data(), req.size())) {
      e.msg = "The connection was reset by the server / network.";
      e.retriable = true;
      return false;
    }
    rsp = Response();
    if (!read_headers(conn, rsp, e)) return false;
    bool redirect = rsp.status == 301 || rsp.status == 302 || rsp.status == 303 || rsp.status == 307 || rsp.status == 308;
    if (redirect) {
      if (rsp.location.empty()) { e.msg = status_text(rsp.status, "redirect without Location header"); e.retriable = false; return false; }
      url = resolve_location(u, rsp.location);
      continue;
    }
    return true;
  }
  e.msg = status_text(310, "too many redirects");
  e.retriable = false;
  return false;
}

// --------------------------------------------------------------------------
// One connection attempt for one chunk
// --------------------------------------------------------------------------
enum FetchResult { F_DONE, F_INTERRUPTED, F_ERROR };

static FetchResult fetch(Chunk *c, Err &e) {
  const bool use_range = g_cfg.range;
  if (!use_range && c->downloaded > 0) c->downloaded = 0;      // no Range -> must restart from byte 0
  const long long offset = c->start + c->downloaded;
  if (use_range) wlog(c->idx, "GET Range: bytes=%lld-%s", offset, c->end >= 0 ? std::to_string(c->end).c_str() : "");
  else wlog(c->idx, "GET (whole file, no Range)");

  Conn conn(c);
  Response rsp;
  if (!open_stream(conn, g_cfg.url, use_range, offset, c->end, rsp, e)) return F_ERROR;

  if (use_range) {
    if (rsp.status != 206) {
      e.msg = status_text(rsp.status, "server ignored the Range header");
      e.retriable = rsp.status >= 500 || rsp.status == 429;
      return F_ERROR;
    }
    if (rsp.cr_start != offset) {
      e.msg = status_text(206, "server sent a wrong byte range");
      e.retriable = false;
      return F_ERROR;
    }
  } else if (rsp.status != 200) {
    e.msg = status_text(rsp.status);
    e.retriable = rsp.status >= 500 || rsp.status == 429;
    return F_ERROR;
  }
  if (rsp.chunked) {
    e.msg = "Server used chunked transfer-encoding, which this engine does not support.";
    e.retriable = false;
    return F_ERROR;
  }

  FILE *fp = fopen(c->path.c_str(), c->downloaded > 0 ? "ab" : "wb");
  if (!fp) {
    e.msg = std::string("Cannot write temporary file: ") + strerror(errno);
    e.retriable = false;
    return F_ERROR;
  }
  std::vector<char> buf(kBuffer);
  const char *pend = rsp.leftover.data();
  size_t pend_n = rsp.leftover.size();
  FetchResult result = F_ERROR;
  bool eof = false;

  for (;;) {
    if (g_stop) { result = F_INTERRUPTED; break; }
    if (g_paused) {
      if (use_range) {
        wlog(c->idx, "Pausing - closing connection (will reconnect with Range on resume)");
        result = F_INTERRUPTED;
        break;
      }
      if (!wait_while_paused(c)) { result = F_INTERRUPTED; break; }   // no Range: keep the socket open
    }
    size_t want = kBuffer;
    if (c->length() >= 0) {
      long long remaining = c->length() - c->downloaded;
      if (remaining <= 0) { result = F_DONE; break; }
      want = (size_t)std::min<long long>((long long)want, remaining);
    }
    ssize_t n;
    if (pend_n > 0) {                                     // bytes that arrived together with the headers
      n = (ssize_t)std::min(pend_n, want);
      memcpy(buf.data(), pend, (size_t)n);
      pend += n;
      pend_n -= (size_t)n;
    } else {
      n = conn.read(buf.data(), want);
    }
    if (n == 0) { eof = true; break; }
    if (n < 0) {
      if (g_stop) { result = F_INTERRUPTED; break; }
      if (errno == EAGAIN || errno == EWOULDBLOCK || errno == ETIMEDOUT) e.msg = "The connection timed out.";
      else if (errno == ECONNRESET || errno == EPIPE) e.msg = "The connection was reset by the server / network.";
      else e.msg = std::string("Network error: ") + strerror(errno);
      e.retriable = true;
      result = F_ERROR;
      break;
    }
    if (fwrite(buf.data(), 1, (size_t)n, fp) != (size_t)n) {
      e.msg = std::string("Disk write failed: ") + strerror(errno);
      e.retriable = false;
      result = F_ERROR;
      break;
    }
    c->downloaded += n;                                    // single writer -> atomic add is enough
  }
  if (fclose(fp) != 0 && result != F_ERROR) {
    e.msg = std::string("Disk write failed: ") + strerror(errno);
    e.retriable = false;
    result = F_ERROR;
  }
  if (eof) {
    if (c->length() < 0 || c->downloaded >= c->length()) result = F_DONE;
    else {
      e.msg = "Connection closed early (" + human(c->downloaded) + " of " + human(c->length()) + ")";
      e.retriable = true;
      result = F_ERROR;
    }
  }
  return result;
}

// --------------------------------------------------------------------------
// The worker pthread: one per chunk
// --------------------------------------------------------------------------
static void *worker_main(void *arg) {
  Chunk *c = (Chunk *)arg;
  char name[32];
  snprintf(name, sizeof name, "idm-worker-%d", c->idx + 1);
#ifdef __linux__
  pthread_setname_np(pthread_self(), name);               // visible in /proc/<pid>/task/*/comm
#endif
  wlog(c->idx, "pthread worker running: tid=%ld pthread_self=0x%lx name=%s",
       (long)syscall(SYS_gettid), (unsigned long)pthread_self(), name);
  c->state = 'D';
  int attempts = 0;
  bool finished_ok = false;

  while (!g_stop) {
    if (!wait_while_paused(c)) break;
    if (c->length() >= 0 && c->downloaded >= c->length()) { finished_ok = true; break; }
    long long before = c->downloaded;
    Err err;
    FetchResult r = fetch(c, err);
    if (r == F_DONE) {
      finished_ok = true;
      wlog(c->idx, "Finished (%s)", human(c->downloaded).c_str());
      break;
    }
    if (r == F_INTERRUPTED) continue;                      // paused: loop waits, then reconnects
    if (g_stop) break;
    if (c->downloaded > before) attempts = 0;              // progress -> reset retry budget
    if (!err.retriable || attempts >= g_cfg.retries) {
      c->state = 'E';
      wlog(c->idx, "Giving up: %s", err.msg.c_str());
      fail("Chunk " + std::to_string(c->idx + 1) + " failed: " + err.msg);
      break;
    }
    ++attempts;
    c->state = 'R';
    double delay = std::min(0.5 * (double)(1 << (attempts - 1)), 8.0);
    wlog(c->idx, "Retry %d/%d in %.1fs after error: %s", attempts, g_cfg.retries, delay, err.msg.c_str());
    sleep_interruptible(delay);
    if (!g_stop) c->state = 'D';
  }
  if (finished_ok) c->state = 'F';
  else if (c->state != 'E') c->state = 'S';
  g_finished.fetch_add(1);
  return nullptr;
}

// --------------------------------------------------------------------------
// main thread: spawn workers, read commands, report progress
// --------------------------------------------------------------------------
static void report_progress() {
  for (size_t i = 0; i < g_chunks.size(); ++i) {
    Chunk *c = g_chunks[i];
    emit("P %d %lld %c", c->idx, (long long)c->downloaded, (char)c->state);
  }
}

static void handle_command(const std::string &cmd) {
  if (cmd == "PAUSE") {
    pthread_mutex_lock(&g_mu);
    g_paused = true;
    pthread_mutex_unlock(&g_mu);
    wlog(-1, "PAUSE received");
  } else if (cmd == "RESUME") {
    pthread_mutex_lock(&g_mu);
    g_paused = false;
    pthread_cond_broadcast(&g_cv);                         // wake every paused worker
    pthread_mutex_unlock(&g_mu);
    wlog(-1, "RESUME received");
  } else if (cmd == "CANCEL") {
    g_cancelled = true;
    g_paused = false;
    wlog(-1, "CANCEL received");
    request_stop();
  }
}

static bool parse_chunk_spec(const char *spec, Chunk *c) {
  // idx:start:end:path   (path may itself contain ':')
  std::string s = spec;
  size_t a = s.find(':'), b = a == std::string::npos ? a : s.find(':', a + 1),
         d = b == std::string::npos ? b : s.find(':', b + 1);
  if (d == std::string::npos) return false;
  c->idx = atoi(s.substr(0, a).c_str());
  c->start = atoll(s.substr(a + 1, b - a - 1).c_str());
  c->end = atoll(s.substr(b + 1, d - b - 1).c_str());
  c->path = s.substr(d + 1);
  return !c->path.empty();
}

int main(int argc, char **argv) {
  signal(SIGPIPE, SIG_IGN);
  for (int i = 1; i < argc; ++i) {
    if (!strcmp(argv[i], "--version")) {
      printf("%s tls=%s\n", kVersion, kTlsAvailable ? "yes" : "no");
      return 0;
    }
  }
  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    if (a == "--url" && i + 1 < argc) g_cfg.url = argv[++i];
    else if (a == "--timeout" && i + 1 < argc) g_cfg.timeout = std::max(1, atoi(argv[++i]));
    else if (a == "--retries" && i + 1 < argc) g_cfg.retries = std::max(0, atoi(argv[++i]));
    else if (a == "--range" && i + 1 < argc) g_cfg.range = atoi(argv[++i]) != 0;
    else if (a == "--chunk" && i + 1 < argc) {
      Chunk *c = new Chunk();
      pthread_mutex_init(&c->fd_mu, nullptr);
      if (!parse_chunk_spec(argv[++i], c)) { fprintf(stderr, "bad --chunk spec\n"); return 2; }
      g_chunks.push_back(c);
    }
  }
  if (g_cfg.url.empty() || g_chunks.empty() || (int)g_chunks.size() > kMaxChunks) {
    fprintf(stderr, "usage: idm_engine --url URL [--range 0|1] [--timeout S] [--retries N] --chunk idx:start:end:path ...\n");
    return 2;
  }
#ifdef USE_OPENSSL
  g_ssl_ctx = SSL_CTX_new(TLS_client_method());
  SSL_CTX_set_default_verify_paths(g_ssl_ctx);
  SSL_CTX_set_verify(g_ssl_ctx, SSL_VERIFY_PEER, nullptr);
#endif

  // ---- create the worker pthreads (one per chunk) ----
  int created = 0;
  for (size_t i = 0; i < g_chunks.size(); ++i) {
    Chunk *c = g_chunks[i];
    int rc = pthread_create(&c->tid, nullptr, worker_main, c);
    wlog(-1, "pthread_create chunk %d rc=%d", c->idx + 1, rc);
    if (rc != 0) { fail("pthread_create failed: " + std::string(strerror(rc))); break; }
    ++created;
  }
  emit("READY %ld %d", (long)getpid(), created);
  if (created != (int)g_chunks.size()) g_finished += (int)g_chunks.size() - created;

  // ---- main thread loop: commands in, progress out ----
  std::string inbuf;
  bool stdin_open = true;
  while (g_finished.load() < (int)g_chunks.size()) {
    if (stdin_open) {
      struct pollfd p = {0, POLLIN, 0};
      int pr = poll(&p, 1, 100);
      if (pr > 0 && (p.revents & (POLLIN | POLLHUP | POLLERR))) {
        char tmp[256];
        ssize_t k = read(0, tmp, sizeof tmp);
        if (k <= 0) {                                      // parent died / closed pipe -> stop everything
          stdin_open = false;
          handle_command("CANCEL");
        } else {
          inbuf.append(tmp, (size_t)k);
          size_t nl;
          while ((nl = inbuf.find('\n')) != std::string::npos) {
            std::string line = inbuf.substr(0, nl);
            inbuf.erase(0, nl + 1);
            while (!line.empty() && (line.back() == '\r' || line.back() == ' ')) line.pop_back();
            handle_command(line);
          }
        }
      }
    } else {
      usleep(100000);
    }
    report_progress();
  }
  for (size_t i = 0; i < g_chunks.size(); ++i)
    if (i < (size_t)created) pthread_join(g_chunks[i]->tid, nullptr);   // wait for every worker
  report_progress();

  if (g_cancelled) emit("END cancelled");
  else if (!g_fail_msg.empty()) emit("END error %s", g_fail_msg.c_str());
  else {
    bool all = true;
    for (size_t i = 0; i < g_chunks.size(); ++i) all = all && g_chunks[i]->state == 'F';
    if (all) emit("END ok");
    else emit("END error Download engine stopped before all chunks finished.");
  }
  return 0;
}
