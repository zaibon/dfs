#!/bin/sh
tmux new-session -d './metadata-server -address "localhost:50051"'
tmux split-window -v './data-server -address "localhost:50052" -meta "localhost:50051" -id data1 -storage /tmp/data1'
tmux split-window -h './data-server -address "localhost:50053" -meta "localhost:50051" -id data2 -storage /tmp/data2'
tmux split-window -h './data-server -address "localhost:50054" -meta "localhost:50051" -id data3 -storage /tmp/data3'
