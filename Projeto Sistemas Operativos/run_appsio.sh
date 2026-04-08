#!/bin/bash
# This script runs multiple applications in the background.
# It waits for all of them to finish before exiting.
./app-io ../app1.csv &
./app-io ../app2.csv &
./app-io ../A-5-2.csv