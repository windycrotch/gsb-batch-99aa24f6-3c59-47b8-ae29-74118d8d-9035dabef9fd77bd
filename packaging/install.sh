#!/bin/sh

set -eu

if [ "$(id -u)" -ne 0 ]; then
    echo "Mullsmith must be installed as root." >&2
    exit 1
fi

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)

# Release archives place install.sh and mullsmith at their root. In a source
# checkout this script remains under packaging/ and make writes bin/mullsmith.
content_root="$script_dir"
binary="$content_root/mullsmith"
if [ ! -f "$binary" ] && [ -f "$script_dir/../go.mod" ]; then
    content_root=$(CDPATH= cd -- "$script_dir/.." && pwd)
    binary="$content_root/mullsmith"
    if [ ! -f "$binary" ]; then
        binary="$content_root/bin/mullsmith"
    fi
fi

config_source="$content_root/configs/config.yaml"
endpoints_source="$content_root/configs/endpoints.yaml"
profiles_source="$content_root/configs/thinking-profiles.yaml"
service_source="$content_root/packaging/systemd/mullsmith.service"
readme_source="$content_root/README.md"
guide_source="$content_root/GUIDE.md"
license_source="$content_root/LICENSE"
third_party_notices_source="$content_root/THIRD_PARTY_NOTICES.md"
third_party_licenses_source="$content_root/THIRD_PARTY_LICENSES"

for required_file in \
    "$binary" \
    "$config_source" \
    "$endpoints_source" \
    "$profiles_source" \
    "$service_source" \
    "$readme_source" \
    "$guide_source" \
    "$license_source" \
    "$third_party_notices_source"
do
    if [ ! -f "$required_file" ]; then
        echo "Required installation file is missing: $required_file" >&2
        exit 1
    fi
done

if ! command -v systemctl >/dev/null 2>&1; then
    echo "The Mullsmith installer requires systemd to enable and start the service." >&2
    exit 1
fi

if [ ! -d "$third_party_licenses_source" ]; then
    echo "Required installation directory is missing: $third_party_licenses_source" >&2
    exit 1
fi

if ! getent group mullsmith >/dev/null 2>&1; then
    if command -v groupadd >/dev/null 2>&1; then
        groupadd --system mullsmith
    elif command -v addgroup >/dev/null 2>&1; then
        addgroup -S mullsmith
    else
        echo "Cannot create the mullsmith group: groupadd/addgroup not found." >&2
        exit 1
    fi
fi

if ! id mullsmith >/dev/null 2>&1; then
    if command -v useradd >/dev/null 2>&1; then
        useradd --system --gid mullsmith --home-dir /nonexistent --shell /usr/sbin/nologin mullsmith
    elif command -v adduser >/dev/null 2>&1; then
        adduser -S -D -H -G mullsmith -s /sbin/nologin mullsmith
    else
        echo "Cannot create the mullsmith user: useradd/adduser not found." >&2
        exit 1
    fi
fi

install -m 0755 "$binary" /usr/local/bin/mullsmith
install -d -o root -g mullsmith -m 0750 /etc/mullsmith
install -d -o mullsmith -g mullsmith -m 0700 /var/lib/mullsmith
install -d -o root -g root -m 0755 /usr/local/share/mullsmith
install -o root -g root -m 0644 "$readme_source" /usr/local/share/mullsmith/README.md
install -o root -g root -m 0644 "$guide_source" /usr/local/share/mullsmith/GUIDE.md
install -o root -g root -m 0644 "$license_source" /usr/local/share/mullsmith/LICENSE
install -o root -g root -m 0644 "$third_party_notices_source" /usr/local/share/mullsmith/THIRD_PARTY_NOTICES.md
install -d -o root -g root -m 0755 /usr/local/share/mullsmith/THIRD_PARTY_LICENSES
cp -R "$third_party_licenses_source/." /usr/local/share/mullsmith/THIRD_PARTY_LICENSES/
find /usr/local/share/mullsmith/THIRD_PARTY_LICENSES -type d -exec chmod 0755 {} +
find /usr/local/share/mullsmith/THIRD_PARTY_LICENSES -type f -exec chmod 0644 {} +

install_config_if_missing() {
    source_file=$1
    destination_file=$2

    if [ -e "$destination_file" ]; then
        echo "Preserving existing $destination_file"
    else
        install -o root -g mullsmith -m 0640 "$source_file" "$destination_file"
        echo "Installed $destination_file"
    fi
}

install_config_if_missing "$config_source" /etc/mullsmith/config.yaml
install_config_if_missing "$endpoints_source" /etc/mullsmith/endpoints.yaml
install_config_if_missing "$profiles_source" /etc/mullsmith/thinking-profiles.yaml

# Preserve an existing secrets file; otherwise install an empty protected one.
if [ -e /etc/mullsmith/env ]; then
    echo "Preserving existing /etc/mullsmith/env"
else
    cat > /etc/mullsmith/env <<'EOF'
# Mullsmith runtime secrets referenced by /etc/mullsmith/config.yaml.
# MULLSMITH_SEARCH_API_KEY=...
EOF
    chown root:mullsmith /etc/mullsmith/env
    chmod 0640 /etc/mullsmith/env
    echo "Installed /etc/mullsmith/env"
fi

service_path=/usr/local/lib/systemd/system/mullsmith.service
install -d -o root -g root -m 0755 /usr/local/lib/systemd/system

# Manual installs use systemd's /usr/local vendor-unit path. Local drop-ins
# and full-unit overrides under /etc remain untouched.
service_unit=$(mktemp)
trap 'rm -f -- "$service_unit"' 0
trap 'exit 1' HUP INT TERM
sed 's@Documentation=file:/usr/share/doc/mullsmith/README.md@Documentation=file:/usr/local/share/mullsmith/README.md@' \
    "$service_source" > "$service_unit"
install -m 0644 "$service_unit" "$service_path"
rm -f -- "$service_unit"
trap - 0 HUP INT TERM

if [ -e /etc/systemd/system/mullsmith.service ]; then
    echo "WARNING: /etc/systemd/system/mullsmith.service overrides the updated vendor unit." >&2
    echo "Move local settings into a drop-in with 'systemctl edit mullsmith' to receive unit updates." >&2
    echo "See GUIDE.md for drop-in configuration and HTTPS setup." >&2
fi

systemctl daemon-reload
systemctl enable mullsmith.service
# Restart also starts an inactive service and loads the new binary on upgrades.
systemctl restart mullsmith.service
echo "Enabled and started the Mullsmith service."

echo ""
echo "TLS is OFF by default: mullsmith serves plain HTTP on port 3210 on"
echo "every interface for immediate trusted-LAN access. Do not forward that"
echo "port from the internet without TLS. To serve HTTPS with certbot"
echo "certificates, run 'systemctl edit mullsmith' and add the [Service]"
echo "certificate-staging drop-in shown in GUIDE.md, replacing YOUR.HOSTNAME."
echo "Set server.tls.enabled: true. Local drop-ins are preserved on upgrades."

echo "Installed Mullsmith to /usr/local/bin/mullsmith"
echo ""
echo "Create the first account with:"
echo "  sudo -u mullsmith /usr/local/bin/mullsmith -config /etc/mullsmith/config.yaml admin create-user \\"
echo "    -email you@example.org -name 'Your name' -password 'password at least 10 characters'"
echo ""
echo "Open http://YOUR-SERVER-IP:3210 and log in to check the installation."
echo "Then edit /etc/mullsmith/config.yaml (llm.endpoint and model at minimum)"
echo "and /etc/mullsmith/env, then validate and restart:"
echo "  sudo -u mullsmith sh -c 'set -a; . /etc/mullsmith/env; set +a; /usr/local/bin/mullsmith -config /etc/mullsmith/config.yaml -check-config'"
echo "  systemctl restart mullsmith"
