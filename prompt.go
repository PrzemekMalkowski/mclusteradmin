// Copyright (C) 2026  Przemysław Malkowski
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License version 3 as
// published by the Free Software Foundation.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program. If not, see <https://www.gnu.org/licenses/>.

// Asks for credentials in the terminal.

package main

import (
	"bufio"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"golang.org/x/term"
)

type login struct{ user, password string }

// askLogin asks for credentials of a part of the cluster, telling why. last is
// the login that worked for lastPart, if any. It returns false to go without.
type askLogin func(part, why string, last login, lastPart string) (login, bool)

// terminalLogin is the askLogin of a terminal, nil if nobody is there to ask.
func terminalLogin() askLogin {
	fd := int(os.Stdin.Fd())
	if !term.IsTerminal(fd) || !term.IsTerminal(int(os.Stderr.Fd())) {
		return nil
	}
	lines := bufio.NewReader(os.Stdin)
	return func(part, why string, last login, lastPart string) (login, bool) {
		same := ""
		if lastPart != "" {
			same = `, "=" for the login of ` + lastPart
		}
		fmt.Fprintf(os.Stderr, "\n%s: %s\n", part, why)
		for {
			fmt.Fprintf(os.Stderr, "  User name there (Enter to leave it out%s): ", same)
			line, err := lines.ReadString('\n')
			user := strings.TrimSpace(line)
			if err != nil || user == "" {
				if err != nil {
					fmt.Fprintln(os.Stderr)
				}
				return login{}, false
			}
			if user == "=" && lastPart != "" {
				return last, true
			}
			fmt.Fprint(os.Stderr, "  Password: ")
			password, err := readPassword(fd)
			if err != nil {
				return login{}, false
			}
			if password != "" {
				return login{user, password}, true
			}
			fmt.Fprintln(os.Stderr, "  No password was given")
		}
	}
}

// readPassword reads a line that is not shown. Ctrl-C must not leave the
// terminal like that.
func readPassword(fd int) (string, error) {
	state, err := term.GetState(fd)
	if err != nil {
		return "", err
	}
	stop, done := make(chan os.Signal, 1), make(chan struct{})
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	defer func() {
		signal.Stop(stop)
		close(done)
	}()
	go func() {
		select {
		case <-stop:
			_ = term.Restore(fd, state)
			fmt.Fprintln(os.Stderr)
			os.Exit(130)
		case <-done:
		}
	}()
	password, err := term.ReadPassword(fd)
	fmt.Fprintln(os.Stderr)
	return string(password), err
}
