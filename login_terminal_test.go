//go:build linux

package agents

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// Run Login with a real controlling terminal. Its native child has a separate
// process group, so inheriting the terminal as stdin would stop it with SIGTTIN.
func TestLoginReadsForegroundTerminal(t *testing.T) {
	if os.Getenv("UNIVERSAL_LOGIN_TERMINAL_RUNTIME") == "" {
		t.Parallel()
	}
	testLoginTerminal(t, false)
}

func TestLoginCancellationRestoresTerminal(t *testing.T) {
	if os.Getenv("UNIVERSAL_LOGIN_TERMINAL_RUNTIME") == "" {
		t.Parallel()
	}
	testLoginTerminal(t, true)
}

func testLoginTerminal(t *testing.T, cancelLogin bool) {
	if root := os.Getenv("UNIVERSAL_LOGIN_TERMINAL_RUNTIME"); root != "" {
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGUSR1)
		defer stop()
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		err := (&SDKRuntime{Directory: root}).Login(ctx, Claude, LoginOptions{})
		if cancelLogin && !errors.Is(err, context.Canceled) {
			t.Fatal("login did not report cancellation", err)
		}
		if !cancelLogin && err != nil {
			t.Fatal(err)
		}
		fmt.Println("host-input-ready")
		line, err := bufio.NewReader(os.Stdin).ReadString('\n')
		if err != nil || line != "host-input\n" {
			t.Fatal("host could not read input after login", err)
		}
		return
	}
	master, err := os.OpenFile("/dev/ptmx", os.O_RDWR|syscall.O_NOCTTY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer master.Close()
	if err := unix.IoctlSetPointerInt(int(master.Fd()), unix.TIOCSPTLCK, 0); err != nil {
		t.Fatal(err)
	}
	number, err := unix.IoctlGetInt(int(master.Fd()), unix.TIOCGPTN)
	if err != nil {
		t.Fatal(err)
	}
	slave, err := os.OpenFile(fmt.Sprintf("/dev/pts/%d", number), os.O_RDWR|syscall.O_NOCTTY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer slave.Close()

	marker := filepath.Join(t.TempDir(), "signed-in")
	r := fixtureRuntime(t, Claude, "FIXTURE_LOGIN_INPUT="+marker)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, binary, "-test.run=^"+t.Name()+"$")
	cmd.Env = mergeEnv(os.Environ(), append(r.Env, "UNIVERSAL_LOGIN_TERMINAL_RUNTIME="+r.Directory))
	cmd.Stdin, cmd.Stdout, cmd.Stderr = slave, slave, slave
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true, Setctty: true, Ctty: 0}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	// Closing the parent's slave lets the master reach EOF after the subprocess.
	slave.Close()
	read := make(chan string, 1)
	go func() {
		var transcript string
		scanner := bufio.NewScanner(master)
		for scanner.Scan() {
			line := scanner.Text()
			transcript += line + "\n"
			if line == "login-input-ready" {
				if cancelLogin {
					_ = cmd.Process.Signal(syscall.SIGUSR1)
				} else {
					_, _ = master.Write([]byte("synthetic-authorization-code\n"))
				}
			}
			if line == "host-input-ready" {
				_, _ = master.Write([]byte("host-input\n"))
			}
		}
		read <- transcript
	}()
	if err := cmd.Wait(); err != nil {
		master.Close()
		t.Fatalf("terminal login failed: %v\n%s", err, <-read)
	}
	master.Close()
	<-read
	if _, err := os.Stat(marker); !cancelLogin && err != nil {
		t.Fatal("native login did not receive terminal input", err)
	}
}
