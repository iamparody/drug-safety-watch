#!/bin/bash
# Called by fda_client.py — writes API response to $2, exits with curl status
curl -s --max-time 120 "$1" -o "$2"
