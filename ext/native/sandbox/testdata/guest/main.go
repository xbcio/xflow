// Command guest is the sandboxed program used by the sandbox integration
// tests. argv[1] selects a behaviour; every mode prints plain text on stdout.
package main

import (
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Println("usage: guest <mode>")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "echo":
		fmt.Println("hello", strings.Join(os.Args[2:], " "))
		fmt.Fprintln(os.Stderr, "to-stderr")
	case "stdin":
		var b [64]byte
		n, _ := os.Stdin.Read(b[:])
		fmt.Printf("got:%s\n", b[:n])
	case "exit":
		n, _ := strconv.Atoi(os.Args[2])
		os.Exit(n)
	case "env":
		fmt.Println(strings.Join(os.Environ(), ","))
	case "info":
		info()
	case "sleep":
		time.Sleep(time.Hour)
	case "sleeptree":
		// A child that must die with the parent when the cgroup is killed.
		c := exec.Command("/app/bin", "sleep")
		if err := c.Start(); err != nil {
			fmt.Println("start child:", err)
			os.Exit(1)
		}
		fmt.Println("ready", c.Process.Pid)
		time.Sleep(time.Hour)
	case "membomb":
		var hold [][]byte
		for {
			b := make([]byte, 8<<20)
			for i := range b {
				b[i] = 1
			}
			hold = append(hold, b)
		}
	case "forkbomb":
		ok := 0
		for i := 0; i < 200; i++ {
			c := exec.Command("/app/bin", "sleep")
			if err := c.Start(); err != nil {
				break
			}
			ok++
		}
		fmt.Println("spawned", ok)
		os.Exit(0)
	case "writebin":
		_, err := os.OpenFile("/app/bin", os.O_WRONLY, 0)
		fmt.Println("write /app/bin:", errStr(err))
		_, err = os.Create("/newfile")
		fmt.Println("create /newfile:", errStr(err))
		_, err = os.Create("/tmp/ok")
		fmt.Println("create /tmp/ok:", errStr(err))
	case "net":
		c, err := net.DialTimeout("tcp", "1.1.1.1:53", time.Second)
		if c != nil {
			c.Close()
		}
		fmt.Println("external dial:", errStr(err))
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			fmt.Println("loopback listen:", err)
			break
		}
		c, err = net.Dial("tcp", l.Addr().String())
		fmt.Println("loopback dial:", errStr(err))
		if c != nil {
			c.Close()
		}
		b, _ := os.ReadFile("/proc/net/dev")
		var names []string
		for _, line := range strings.Split(string(b), "\n")[2:] {
			if i := strings.Index(line, ":"); i > 0 {
				names = append(names, strings.TrimSpace(line[:i]))
			}
		}
		fmt.Println("interfaces:", strings.Join(names, ","))
	case "passwd":
		b, err := os.ReadFile("/etc/passwd")
		fmt.Println("passwd:", errStr(err), len(b))
		_, err = os.ReadDir("/home")
		fmt.Println("home:", errStr(err))
	case "ptrace":
		// PTRACE_TRACEME = 0. The seccomp filter kills the process.
		_, _, e := syscall.RawSyscall(syscall.SYS_PTRACE, 0, 0, 0)
		fmt.Println("ptrace returned", e)
	default:
		fmt.Println("unknown mode", os.Args[1])
		os.Exit(2)
	}
}

func errStr(err error) string {
	if err == nil {
		return "ok"
	}
	return "error: " + err.Error()
}

func info() {
	fmt.Println("pid", os.Getpid(), "uid", os.Getuid(), "gid", os.Getgid(), "args0", os.Args[0])
	b, _ := os.ReadFile("/proc/self/status")
	for _, line := range strings.Split(string(b), "\n") {
		for _, k := range []string{"CapEff:", "CapBnd:", "NoNewPrivs:", "Seccomp:"} {
			if strings.HasPrefix(line, k) {
				fmt.Println(strings.Join(strings.Fields(line), " "))
			}
		}
	}
	var lim syscall.Rlimit
	_ = syscall.Getrlimit(syscall.RLIMIT_NOFILE, &lim)
	fmt.Println("nofile", lim.Cur)
	var st syscall.Statfs_t
	_ = syscall.Statfs("/tmp", &st)
	fmt.Println("tmpbytes", int64(st.Blocks)*int64(st.Bsize))
	h, _ := os.Hostname()
	fmt.Println("hostname", h)
}
