#!/bin/bash
export TZ=UTC

# Function to read values from config.yml using yq
read_config() {
    yq "$1" config.yml
}
base_folder=$(read_config '.base_folder')
base_folder=$(echo "$base_folder" | sed 's/^"//' | sed 's/"$//')
TO=$(read_config '.backup_email')
TO=$(echo "$TO" | sed 's/^"//' | sed 's/"$//')

# Define file paths
log_folder=$(read_config '.log_folder')
log_folder=$(echo "$log_folder" | sed 's/^"//' | sed 's/"$//')
log_file="${log_folder}/mastodon_streamer.log"
heartbeat_file="${log_folder}/heartbeat_servers.txt"
error_file="${log_folder}/error_servers.txt"
servers_with_errors_no_heartbeat_file="${log_folder}/servers_with_errors_no_heartbeat.txt"
existing_servers_file="${log_folder}/existing_servers.txt"
filtered_servers_file="${log_folder}/filtered_servers_with_errors_no_heartbeat.txt"
formatted_errors_file="${log_folder}/formatted_errors.txt"

# Failure counter file
failure_counter_file="${log_folder}/failure_counters.txt"
touch "$failure_counter_file"

# Servers that sent a heartbeat
grep -F "Received heartbeat" "$log_file" \
  | sed -n 's/.*DEBUG:\([^ ]*\) - Received heartbeat\..*/\1/p' \
  | sort -u > "$heartbeat_file"

# All error lines
grep "ERROR" "$log_file" \
  | grep -vF "Failed to load server configuration from Google Sheet" \
  | sed 's/^[^:]*:ERROR: //' \
  | awk '{ $1=$2=""; sub(/^  */, ""); print "ERROR: " $0 }' \
  | sort -u > "$error_file"

# Drop error lines that mention a server which also sent a heartbeat
if [[ -s "$heartbeat_file" ]]; then
    grep -vFf "$heartbeat_file" "$error_file" > "$servers_with_errors_no_heartbeat_file"
else
    cp "$error_file" "$servers_with_errors_no_heartbeat_file"
fi

# Set the path to your data directory
data_directory="$base_folder"
today=$(date +%F)
year=$(date +%Y)
month=$(date +%m)
today_directory="$data_directory/$year-$month/$today"

# Servers that already produced data today
ls "$today_directory" 2>/dev/null | sed "s/_${today}\.json//" > "$existing_servers_file"

# Filter out servers that already have data today
if [[ -s "$existing_servers_file" ]]; then
    grep -vFf "$existing_servers_file" "$servers_with_errors_no_heartbeat_file" > "$filtered_servers_file"
else
    cp "$servers_with_errors_no_heartbeat_file" "$filtered_servers_file"
fi

# Format: server <tab> error
# server = first https://host in the line (scheme removed)
# error  = text after "streaming server: " if present, otherwise after the last ": "
while IFS= read -r line; do
    [[ -z "$line" ]] && continue

    if [[ "$line" == *"streaming server: "* ]]; then
        err="${line##*streaming server: }"
    else
        err="${line##*: }"
    fi

    server=$(echo "$line" | grep -oE 'https?://[A-Za-z0-9._-]+' | head -n1 | sed 's#^https\?://##')
    if [[ -z "$server" ]]; then
        # No hostname in the line: key by error text so it is visible, not blank
        server="UNKNOWN_$(echo "$err" | tr -c 'A-Za-z0-9\n' '_')"
    fi

    printf '%s\t%s\n' "$server" "$err"
done < "$filtered_servers_file" | sort -u > "$formatted_errors_file"

# Display the formatted results
cat "$formatted_errors_file"

# ---------------- Failure counters ----------------
declare -A counters

# Load existing counters
while read -r server count; do
    [[ -n "$server" && -n "$count" ]] && counters["$server"]=$count
done < "$failure_counter_file"

# Today's failing servers (unique, so each server counts once per day)
today_failing=()
while read -r server; do
    [[ -n "$server" ]] && today_failing+=("$server")
done < <(awk -F'\t' 'NF && $1 != "" {print $1}' "$formatted_errors_file" | sort -u)

# Increment counters for today's failures
for server in "${today_failing[@]}"; do
    counters["$server"]=$(( ${counters["$server"]:-0} + 1 ))
done

# Reset counters for servers that recovered
for server in "${!counters[@]}"; do
    if ! printf '%s\n' "${today_failing[@]}" | grep -qxF "$server"; then
        unset 'counters[$server]'
    fi
done

# Save updated counters
: > "$failure_counter_file"
for server in "${!counters[@]}"; do
    echo "$server ${counters[$server]}" >> "$failure_counter_file"
done

# ---------------- Email alert (7+ days) ----------------
alert_needed=false
alert_file="${log_folder}/servers_failing_7_days.txt"
email_body="${log_folder}/email_body.txt"

: > "$alert_file"

for server in "${!counters[@]}"; do
    days=${counters[$server]}
    if (( days >= 7 )); then
        alert_needed=true
        awk -F'\t' -v s="$server" -v d="$days" \
            '$1 == s { printf "%s\t%s days\t%s\n", $1, d, $2 }' \
            "$formatted_errors_file" >> "$alert_file"
    fi
done

if $alert_needed; then
    {
        echo "Servers failing for 7+ days"
        echo ""
        printf "%s\t%s\t%s\n" "SERVER" "DAYS" "ERROR"
        sort -u "$alert_file"
    } > "$email_body"

    echo "Sending email: servers failing for 7+ days..."
    mailx -s "Servers failing for 7+ days" "$TO" < "$email_body"
fi

# Remove temporary files
rm -f "$heartbeat_file" "$error_file" "$servers_with_errors_no_heartbeat_file" \
      "$existing_servers_file" "$filtered_servers_file" "$formatted_errors_file"