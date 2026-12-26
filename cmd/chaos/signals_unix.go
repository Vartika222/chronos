//go:build !windows

package main

import "syscall"

const sigStop, sigCont = syscall.SIGSTOP, syscall.SIGCONT
