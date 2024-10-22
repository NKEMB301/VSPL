#!/bin/sh

sleep 30

export TZ='GMT-5:30'
sleep 1

# Ensure log files are created
LOGFILE="/tmp/ambicam.log"    # Main log file
P2P_LOGFILE="/tmp/logfile.log"  # P2Pambicam log file
touch "$LOGFILE"
touch "$P2P_LOGFILE"

# Function to log messages
log_message() {
    echo "$(date '+%Y-%m-%d %H:%M:%S') - $1" >> "$LOGFILE"
}

# Function to set LD_LIBRARY_PATH with continuous retry
set_ld_library_path() {
    while true; do
        export LD_LIBRARY_PATH="/mny/mtd/ipc/ambicam/"
        if [ "$LD_LIBRARY_PATH" = "/mny/mtd/ipc/ambicam/" ]; then
            log_message "LD_LIBRARY_PATH set to $LD_LIBRARY_PATH"
            break
        else
            log_message "Failed to set LD_LIBRARY_PATH, retrying..."
            sleep 1
        fi
    done
}

# Function to check internet connectivity with continuous retry
check_internet() {
    log_message "Checking internet connection..."
    while true; do
        if ping -c 1 -W 1 8.8.8.8 > /dev/null 2>&1; then
            log_message "Internet is available."
            return 0
        else
            log_message "No internet connection. Retrying..."
            sleep 5
        fi
    done
}

# Function to start a process if not already running
start_process() {
    local command=$1
    local process_name=$2
    local options=$3

    if ps | grep -v grep | grep -w "$process_name" > /dev/null; then
        log_message "$process_name is already running. Skipping start."
    else
        log_message "Starting $process_name..."
        chmod +x "$command" 2>/dev/null
        $command $options >> "$P2P_LOGFILE" 2>&1 &
        if [ $? -eq 0 ]; then
            log_message "$process_name started successfully."
        else
            log_message "Failed to start $process_name."
        fi
    fi
}

# Function to kill a process by name
kill_process() {
    local process_name=$1
    log_message "Killing $process_name..."
    ps | grep -v grep | grep -w "$process_name" | awk '{print $1}' | while read pid; do
        kill "$pid"
        if [ $? -eq 0 ]; then
            log_message "Killed process $pid ($process_name)."
        else
            log_message "Failed to kill $process_name with PID $pid."
        fi
    done
}

# Function to monitor P2Pambicam log for specific events
monitor_P2Pambicam_log() {
    tail -F "$P2P_LOGFILE" | while read line; do
        if echo "$line" | grep -q "ping frps"; then
            log_message "Ping to frps detected."
        fi

        if echo "$line" | grep -q "new proxy response buffer unmarshal faild"; then
            log_message "Proxy buffer unmarshal failed detected. Restarting P2Pambicam..."
            kill_process "P2Pambicam"
            start_process "/mny/mtd/ipc/ambicam/P2Pambicam" "P2Pambicam" "-c /mny/mtd/ipc/ambicam/P2Pambicam_min.ini -f -d 7"
        fi
    done
}

# Function to check log file size and delete if larger than 2MB
check_log_size() {
    local max_size=2097152  # 2MB in bytes
    if [ -f "$LOGFILE" ]; then
        local log_size
        log_size=$(stat -c%s "$LOGFILE")
        if [ "$log_size" -gt "$max_size" ]; then
            log_message "Log file size exceeds 2MB. Deleting log file."
            rm -f "$LOGFILE"
            touch "$LOGFILE"
        fi
    fi
}

# Set the environment path with continuous retry
set_ld_library_path

# Wait until internet connection is available
check_internet

log_message "Internet connection available."

# Start MQTT and P2Pambicam processes
start_process "/mny/mtd/ipc/ambicam/MQTT_vcamclient_vspl" "MQTT_vcamclient_vspl" ""
sleep 5
start_process "/mny/mtd/ipc/ambicam/P2Pambicam" "P2Pambicam" "-c /mny/mtd/ipc/ambicam/P2Pambicam_min.ini -f -d 7"

# Start monitoring the P2Pambicam log
monitor_P2Pambicam_log &
log_message "Started monitoring P2Pambicam log."

# Monitor processes continuously
while true; do
    if ! check_internet; then
        log_message "No internet detected, killing processes..."
        kill_process "MQTT_vcamclient_vspl"
        kill_process "P2Pambicam"

        # Wait until internet is available again
        check_internet
        log_message "Internet connection restored, restarting processes..."
        start_process "/mny/mtd/ipc/ambicam/MQTT_vcamclient_vspl" "MQTT_vcamclient_vspl" ""
        sleep 5
        start_process "/mny/mtd/ipc/ambicam/P2Pambicam" "P2Pambicam" "-c /mny/mtd/ipc/ambicam/P2Pambicam_min.ini -f -d 7"
    fi

    # Re-check process status in case of unexpected exit
    if ! ps | grep -v grep | grep -w "MQTT_vcamclient_vspl" > /dev/null; then
        log_message "MQTT_vcamclient_vspl stopped unexpectedly. Restarting..."
        start_process "/mny/mtd/ipc/ambicam/MQTT_vcamclient_vspl" "MQTT_vcamclient_vspl" ""
    fi

    if ! ps | grep -v grep | grep -w "P2Pambicam" > /dev/null; then
        log_message "P2Pambicam stopped unexpectedly. Restarting..."
        start_process "/mny/mtd/ipc/ambicam/P2Pambicam" "P2Pambicam" "-c /mny/mtd/ipc/ambicam/P2Pambicam_min.ini -f -d 7"
    fi
    # Sleep for 60 seconds and then check log file size
    sleep 60
    check_log_size
done

