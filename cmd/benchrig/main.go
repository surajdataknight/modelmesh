// Command benchrig is a small helper for scripts/compare.sh. It runs in a
// container next to the gateway under test and does one job per call:
//
//	benchrig -wait 127.0.0.1:8080 -timeout 2m   wait until a TCP port accepts
//	benchrig -get http://127.0.0.1:9001/_mock/stats   print a response body
//	benchrig -spin                               burn CPU at low priority
//	benchrig -container ID [-filler ID]          measure until SIGTERM
//	benchrig -cpus                               measure only how busy each CPU was
//
// To measure, run it with --pid container:<gateway> --cgroupns host
// -v /sys/fs/cgroup:/cg:ro so it can read the gateway's cgroup and its
// processes. On SIGTERM it prints one JSON line: the CPU time the gateway's
// cgroup used over the window, the peak resident memory (VmHWM) of each
// gateway process, and how busy each CPU of the machine was.
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "benchrig:", err)
		os.Exit(1)
	}
}

func run() error {
	wait := flag.String("wait", "", "wait until this host:port accepts a TCP connection")
	timeout := flag.Duration("timeout", time.Minute, "how long -wait tries")
	get := flag.String("get", "", "print the body of this URL")
	spin := flag.Bool("spin", false, "use CPU until killed")
	ctr := flag.String("container", "", "measure this container (full ID)")
	filler := flag.String("filler", "", "also report the CPU time of this container (full ID)")
	cpus := flag.Bool("cpus", false, "measure only how busy each CPU was")
	cgRoot := flag.String("cgroup-root", "/cg", "where the host's cgroup tree is mounted")
	flag.Parse()

	switch {
	case *wait != "":
		return waitPort(*wait, *timeout)
	case *get != "":
		return getURL(*get)
	case *spin:
		for {
		}
	case *ctr != "" || *filler != "" || *cpus:
		return measure(*cgRoot, *ctr, *filler)
	}
	return errors.New("nothing to do: use -wait, -get, -spin, -container or -cpus")
}

func waitPort(addr string, timeout time.Duration) error {
	end := time.Now().Add(timeout)
	for {
		c, err := net.DialTimeout("tcp", addr, time.Second)
		if err == nil {
			return c.Close()
		}
		if time.Now().After(end) {
			return fmt.Errorf("%s not accepting after %s: %w", addr, timeout, err)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func getURL(url string) error {
	c := http.Client{Timeout: 10 * time.Second}
	resp, err := c.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: %s", url, resp.Status)
	}
	_, err = io.Copy(os.Stdout, resp.Body)
	return err
}

// cgroupDir finds a container's cgroup under the cgroup v2 layouts Docker
// uses: cgroupfs (Docker Desktop) and the systemd driver.
func cgroupDir(root, id string) (string, error) {
	for _, d := range []string{
		filepath.Join(root, "docker", id),
		filepath.Join(root, "system.slice", "docker-"+id+".scope"),
	} {
		if _, err := os.Stat(filepath.Join(d, "cpu.stat")); err == nil {
			return d, nil
		}
	}
	return "", fmt.Errorf("no cgroup found for container %.12s under %s", id, root)
}

// usage returns usage_usec from a cgroup's cpu.stat, or 0 when dir is empty.
func usage(dir string) (int64, error) {
	if dir == "" {
		return 0, nil
	}
	f, err := os.Open(filepath.Join(dir, "cpu.stat"))
	if err != nil {
		return 0, err
	}
	defer f.Close()
	s := bufio.NewScanner(f)
	for s.Scan() {
		if v, ok := strings.CutPrefix(s.Text(), "usage_usec "); ok {
			return strconv.ParseInt(v, 10, 64)
		}
	}
	return 0, fmt.Errorf("%s: no usage_usec", dir)
}

// cpuTimes reads the busy and total ticks of every CPU from /proc/stat.
func cpuTimes() (map[string][2]int64, error) {
	f, err := os.Open("/proc/stat")
	if err != nil {
		return nil, err
	}
	defer f.Close()
	out := map[string][2]int64{}
	s := bufio.NewScanner(f)
	for s.Scan() {
		fs := strings.Fields(s.Text())
		// cpuN user nice system idle iowait irq softirq steal ...
		if len(fs) < 9 || !strings.HasPrefix(fs[0], "cpu") || fs[0] == "cpu" {
			continue
		}
		var v [8]int64
		for i := range v {
			v[i], _ = strconv.ParseInt(fs[i+1], 10, 64)
		}
		var total int64
		for _, x := range v {
			total += x
		}
		out[fs[0]] = [2]int64{total - v[3] - v[4], total}
	}
	return out, s.Err()
}

type proc struct {
	PID   string `json:"pid"`
	Comm  string `json:"comm"`
	VmHWM int64  `json:"vmhwm_kb"`
}

// procs lists the processes this one can see, except itself, with their
// peak resident memory.
func procs() []proc {
	self := strconv.Itoa(os.Getpid())
	var out []proc
	ents, _ := os.ReadDir("/proc")
	for _, e := range ents {
		pid := e.Name()
		if _, err := strconv.Atoi(pid); err != nil || pid == self {
			continue
		}
		comm, _ := os.ReadFile(filepath.Join("/proc", pid, "comm"))
		out = append(out, proc{PID: pid, Comm: strings.TrimSpace(string(comm)), VmHWM: vmHWM(pid)})
	}
	return out
}

func vmHWM(pid string) int64 {
	b, err := os.ReadFile(filepath.Join("/proc", pid, "status"))
	if err != nil {
		return -1
	}
	for _, line := range strings.Split(string(b), "\n") {
		if v, ok := strings.CutPrefix(line, "VmHWM:"); ok {
			fs := strings.Fields(v)
			if len(fs) > 0 {
				n, _ := strconv.ParseInt(fs[0], 10, 64)
				return n
			}
		}
	}
	return -1
}

func measure(root, ctr, filler string) error {
	var gwDir, fillDir string
	var err error
	if ctr != "" {
		if gwDir, err = cgroupDir(root, ctr); err != nil {
			return err
		}
	}
	if filler != "" {
		if fillDir, err = cgroupDir(root, filler); err != nil {
			return err
		}
	}
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)

	t0 := time.Now()
	u0, err := usage(gwDir)
	if err != nil {
		return err
	}
	f0, err := usage(fillDir)
	if err != nil {
		return err
	}
	c0, err := cpuTimes()
	if err != nil {
		return err
	}
	<-sig
	u1, err := usage(gwDir)
	if err != nil {
		return err
	}
	f1, err := usage(fillDir)
	if err != nil {
		return err
	}
	c1, err := cpuTimes()
	if err != nil {
		return err
	}
	window := time.Since(t0)

	busy := map[string]float64{}
	for k, a := range c0 {
		b, ok := c1[k]
		if !ok || b[1] == a[1] {
			continue
		}
		busy[k] = float64(b[0]-a[0]) / float64(b[1]-a[1])
	}
	out := map[string]any{
		"window_s":        window.Seconds(),
		"window_us":       window.Microseconds(),
		"cg_usage_us":     u1 - u0,
		"filler_usage_us": f1 - f0,
		"vcpu_busy":       busy,
	}
	if ctr != "" {
		out["procs"] = procs()
	}
	return json.NewEncoder(os.Stdout).Encode(out)
}
