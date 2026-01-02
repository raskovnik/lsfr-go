#!/bin/bash -e

# This script builds and runs your implementation.
# lsfr will execute this script to start your program.
# "$@" passes command-line arguments from lsfr to your program, e.g.:
#   --working-dir=<path>: Directory where your program should write files


  exec go run $HOME/Projects/distributed-key-value-store/cmd/server/main.go "$@"
#   exec python main.py "$@"
#   exec ./my-program "$@"
