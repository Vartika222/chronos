package main

import "syscall"

// Windows cannot pause a process with a signal: sending these fails, so pause() reports false.
// Only "-role worker" is meant to run there (chaos/machines.sh), and it never pauses anything.
const sigStop, sigCont = syscall.Signal(19), syscall.Signal(18)
