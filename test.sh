#!/bin/sh
sleep 30
export TZ='GMT-5:30'

LOGFILE="/tmp/ambicam.log"    # Log file in /tmp path
P2P_LOGFILE="/tmp/logfile.log"  # xfrpc log file

# Function to log messages
log_message() 
{
    echo "$(date '+%Y-%m-%d %H:%M:%S') - $1" >> "$LOGFILE"
}

# Function to set LD_LIBRARY_PATH
set_ld_library_path() {
    local retries=0
    local max_retries=5
    local success=0

    while [ $retries -lt $max_retries ]; do
        export LD_LIBRARY_PATH="/etc/jffs2/ambicam/"
        if [ "$LD_LIBRARY_PATH" = "/etc/jffs2/ambicam/" ]; then
            log_message "LD_LIBRARY_PATH set to $LD_LIBRARY_PATH"
            success=1
            break
        else
            log_message "Failed to set LD_LIBRARY_PATH, retrying..."
            retries=$((retries + 1))
            sleep 1
        fi
    done

    if [ $success -eq 0 ]; then
        log_message "Failed to set LD_LIBRARY_PATH after $retries attempts. Exiting..."
        exit 1
    fi
}

# Function to check internet connectivity
check_internet() {
    log_message "Checking internet connection..."
    for i in 1 2 3; do
        if ping -c 1 -W 1 8.8.8.8 > /dev/null 2>&1; then
            log_message "Internet is available."
            return 0
        fi
        sleep 1
    done
    log_message "No internet connection."
    return 1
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
        $command $options &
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

# Function to monitor xfrpc log for specific events
monitor_xfrpc_log() {
    tail -F "$P2P_LOGFILE" | while read line; do
        # Check for "ping frps"
        if echo "$line" | grep -q "ping frps"; then
            log_message "Ping to frps detected."
        fi

        # Check for "new proxy response buffer unmarshal failed"
        if echo "$line" | grep -q "new proxy response buffer unmarshal faild"; then
            log_message "Proxy buffer unmarshal failed detected. Restarting P2Pambicam..."
            kill_process "P2Pambicam"
            start_process "/etc/jffs2/ambicam/P2Pambicam" "P2Pambicam" "-c /etc/jffs2/ambicam/P2Pambicam_min.ini -f -d 7"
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
        fi
    fi
}

# Set the environment path
set_ld_library_path

# Wait until internet connection is available
while ! check_internet; do
    log_message "No internet connection. Waiting..."
    sleep 5
done

log_message "Internet connection available."

# Start MQTT and P2Pambicam processes
start_process "/etc/jffs2/ambicam/MQTT_vcamclient_sigma" "MQTT_vcamclient_sigma" ""
sleep 5
start_process "/etc/jffs2/ambicam/P2Pambicam" "P2Pambicam" "-c /etc/jffs2/ambicam/P2Pambicam_min.ini -f -d 7"

# Start monitoring the xfrpc log
monitor_xfrpc_log &
log_message "Started monitoring xfrpc log."

# Monitor processes continuously
while true; do
    if ! check_internet; then
        log_message "No internet detected, killing processes..."
        kill_process "MQTT_vcamclient_sigma"
        kill_process "P2Pambicam"

        while ! check_internet; do
            log_message "Still no internet. Waiting..."
            sleep 5
        done

        log_message "Internet connection restored, restarting processes..."
        start_process "/etc/jffs2/ambicam/MQTT_vcamclient_sigma" "MQTT_vcamclient_sigma" ""
        sleep 5
        start_process "/etc/jffs2/ambicam/P2Pambicam" "P2Pambicam" "-c /etc/jffs2/ambicam/P2Pambicam_min.ini -f -d 7"
    fi

    # Re-check process status in case of unexpected exit
    if ! ps | grep -v grep | grep -w "MQTT_vcamclient_sigma" > /dev/null; then
        log_message "MQTT_vcamclient_sigma stopped unexpectedly. Restarting..."
        start_process "/etc/jffs2/ambicam/MQTT_vcamclient_sigma" "MQTT_vcamclient_sigma" ""
    fi

    if ! ps | grep -v grep | grep -w "P2Pambicam" > /dev/null; then
        log_message "P2Pambicam stopped unexpectedly. Restarting..."
        start_process "/etc/jffs2/ambicam/P2Pambicam" "P2Pambicam" "-c /etc/jffs2/ambicam/P2Pambicam_min.ini -f -d 7"
    fi

    # Sleep for 60 seconds and then check log file size
    sleep 60
    check_log_size
done