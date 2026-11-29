#!/usr/bin/env bash
# One-shot setup for a fresh Ubuntu VM (built for Oracle Cloud Always Free, works on any
# Ubuntu 22.04/24.04 server). Run it on the VM as the default user:
#
#   git clone https://github.com/jindalyash07/streamforge.git
#   bash streamforge/eventflow/deploy/setup-vm.sh
#
# It installs Docker, opens ports 80/443 in the VM's own firewall, writes .env.prod with a
# random database password, and starts the production stack. Safe to re-run: it keeps an
# existing .env.prod and only rebuilds what changed.
set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
APP_DIR="$REPO_DIR/eventflow"
ENV_FILE="$APP_DIR/.env.prod"
COMPOSE=(docker compose -f docker-compose.yml -f docker-compose.prod.yml --env-file "$ENV_FILE")

log() { printf '\n\033[1;36m==> %s\033[0m\n' "$*"; }

if ! grep -qi ubuntu /etc/os-release; then
  echo "This script expects Ubuntu. Install Docker yourself, then run the compose command in deploy/README.md." >&2
  exit 1
fi

log "Installing Docker (skipped if present)"
if ! command -v docker >/dev/null 2>&1; then
  curl -fsSL https://get.docker.com | sudo sh
fi
sudo usermod -aG docker "$USER" || true
sudo systemctl enable --now docker >/dev/null

log "Adding swap if the machine has under 4 GB of memory"
mem_kb=$(awk '/MemTotal/ {print $2}' /proc/meminfo)
if [ "$mem_kb" -lt 4000000 ] && ! swapon --show | grep -q /swapfile; then
  sudo fallocate -l 2G /swapfile
  sudo chmod 600 /swapfile
  sudo mkswap /swapfile >/dev/null
  sudo swapon /swapfile
  echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab >/dev/null
fi

log "Opening ports 80 and 443 in the VM firewall"
# Oracle's Ubuntu images ship iptables rules that reject everything except SSH. The
# cloud-side Security List must ALSO allow 80/443 (see deploy/README.md).
if command -v iptables >/dev/null 2>&1; then
  for rule in "-p tcp --dport 80" "-p tcp --dport 443" "-p udp --dport 443"; do
    # shellcheck disable=SC2086
    sudo iptables -C INPUT $rule -j ACCEPT 2>/dev/null || sudo iptables -I INPUT 1 $rule -j ACCEPT
  done
  if command -v netfilter-persistent >/dev/null 2>&1; then
    sudo netfilter-persistent save >/dev/null
  fi
fi

log "Writing $ENV_FILE (kept if it already exists)"
if [ ! -f "$ENV_FILE" ]; then
  public_ip="${PUBLIC_IP:-$(curl -fsS https://ifconfig.me || true)}"
  if [ -n "${SITE_ADDRESS:-}" ]; then
    site="$SITE_ADDRESS"
  elif [[ "$public_ip" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
    # sslip.io resolves 1-2-3-4.sslip.io to 1.2.3.4, which gives Caddy a hostname it can get
    # a free HTTPS certificate for, with no domain to buy.
    site="${public_ip//./-}.sslip.io"
  else
    site=":80"
  fi
  umask 077
  cat >"$ENV_FILE" <<EOF
POSTGRES_PASSWORD=$(openssl rand -hex 24)
SITE_ADDRESS=$site
EOF
fi
# shellcheck disable=SC1090
source "$ENV_FILE"

log "Building and starting the stack (the first build takes a few minutes)"
cd "$APP_DIR"
sudo "${COMPOSE[@]}" up -d --build --remove-orphans

log "Waiting for the services to report healthy"
for service in order_service payment_service notification_service analytics_service; do
  port=$(case $service in order_service) echo 8000;; payment_service) echo 8001;; notification_service) echo 8002;; analytics_service) echo 8003;; esac)
  for _ in $(seq 1 60); do
    if sudo "${COMPOSE[@]}" exec -T "$service" python -c \
      "import urllib.request; urllib.request.urlopen('http://localhost:$port/health', timeout=3)" >/dev/null 2>&1; then
      echo "  $service healthy"
      continue 2
    fi
    sleep 5
  done
  echo "  $service is not healthy yet. Check: sudo ${COMPOSE[*]} logs $service" >&2
done

if [ "$SITE_ADDRESS" = ":80" ]; then
  url="http://${public_ip:-<your-server-ip>}"
else
  url="https://$SITE_ADDRESS"
fi
log "Done. StreamForge should be live at: $url"
echo "Run the end-to-end check with: bash $APP_DIR/deploy/smoke-test.sh $url"
echo "(Log out and back in once to run docker without sudo.)"
