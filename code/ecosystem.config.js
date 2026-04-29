/**
 * PM2 Ecosystem Config — Full stack
 * - hkjc-signal-receiver (FastAPI :7800)
 * - hkjc-orchestrator (Redis bet_queue producer)
 * - hkjc-tg-bot (Telegram OTP relay + outbox dispatcher)
 * - hkjc-bet-executor (Playwright HKJC automation)
 */

const PROJECT_ROOT = __dirname + '/..';
const PYTHON_DIR = PROJECT_ROOT + '/python';
const NODE_DIR = PROJECT_ROOT + '/node';

module.exports = {
  apps: [
    {
      name: 'hkjc-signal-receiver-hei',
      cwd: PYTHON_DIR,
      script: 'signal_receiver.py',
      interpreter: 'python3',
      env: { PYTHONUNBUFFERED: '1' },
      autorestart: true,
      max_restarts: 10,
      min_uptime: '10s',
      out_file: PROJECT_ROOT + '/data/logs/signal-receiver.out.log',
      error_file: PROJECT_ROOT + '/data/logs/signal-receiver.err.log',
    },
    {
      name: 'hkjc-orchestrator-hei',
      cwd: PYTHON_DIR,
      script: 'bet_orchestrator.py',
      interpreter: 'python3',
      env: { PYTHONUNBUFFERED: '1' },
      autorestart: true,
      max_restarts: 10,
      min_uptime: '10s',
      out_file: PROJECT_ROOT + '/data/logs/orchestrator.out.log',
      error_file: PROJECT_ROOT + '/data/logs/orchestrator.err.log',
    },
    {
      name: 'hkjc-tg-bot-hei',
      cwd: PYTHON_DIR,
      script: 'bot/tg_otp_bot.py',
      interpreter: 'python3',
      env: { PYTHONUNBUFFERED: '1' },
      autorestart: true,
      max_restarts: 10,
      min_uptime: '10s',
      out_file: PROJECT_ROOT + '/data/logs/tg-bot.out.log',
      error_file: PROJECT_ROOT + '/data/logs/tg-bot.err.log',
    },
    {
      // v9.4: pm2 splits `args` by whitespace and breaks the quoted --server-args.
      // Wrap xvfb-run + node call in a shell script so quoting stays intact.
      name: 'hkjc-bet-executor-hei',
      cwd: NODE_DIR,
      script: PROJECT_ROOT + '/scripts/run_executor_xvfb.sh',
      interpreter: 'bash',
      env: { NODE_NO_WARNINGS: '1', HEADLESS: 'false' },
      autorestart: true,  // v9.34: keep alive across crashes; REDELIVERED check prevents double-fire
      max_restarts: 10,
      min_uptime: '15s',
      out_file: PROJECT_ROOT + '/data/logs/bet-executor.out.log',
      error_file: PROJECT_ROOT + '/data/logs/bet-executor.err.log',
    },
    {
      name: 'hkjc-race-scheduler-hei',
      cwd: PYTHON_DIR,
      script: 'race_scheduler.py',
      interpreter: 'python3',
      // PATH needed so subprocess.run(['node', ...]) resolves the node binary
      // for hkjc-api fallback. pm2 strips PATH for python interpreter mode.
      env: {
        PYTHONUNBUFFERED: '1',
        PATH: '/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin',
        REDIS_PREFIX: 'hkjc_hei',
        REDIS_KEY_PREFIX: 'hkjc_hei',
        HKJC_API_CWD: '/root/clawd/hkjc-bet-executor-hei/node',
      },
      autorestart: true,
      max_restarts: 10,
      min_uptime: '10s',
      out_file: PROJECT_ROOT + '/data/logs/race-scheduler.out.log',
      error_file: PROJECT_ROOT + '/data/logs/race-scheduler.err.log',
    },
    {
      name: 'hkjc-tg-bridge-hei',
      cwd: PYTHON_DIR,
      script: 'bot/tg_signal_bridge.py',
      interpreter: 'python3',
      env: { PYTHONUNBUFFERED: '1' },
      autorestart: true,
      max_restarts: 10,
      min_uptime: '10s',
      out_file: PROJECT_ROOT + '/data/logs/tg-bridge.out.log',
      error_file: PROJECT_ROOT + '/data/logs/tg-bridge.err.log',
    },
    {
      name: 'hkjc-mirror-kenny-hei',
      cwd: PYTHON_DIR,
      script: 'bot/mirror_kenny.py',
      interpreter: 'python3',
      env: { PYTHONUNBUFFERED: '1' },
      autorestart: true,
      max_restarts: 10,
      min_uptime: '10s',
      out_file: PROJECT_ROOT + '/data/logs/mirror-kenny.out.log',
      error_file: PROJECT_ROOT + '/data/logs/mirror-kenny.err.log',
    },
  ],
};
