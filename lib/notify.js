'use strict';

const { spawn } = require('child_process');

const WIN_BALLOON_SCRIPT = [
  'Add-Type -AssemblyName System.Windows.Forms',
  'Add-Type -AssemblyName System.Drawing',
  '$n = New-Object System.Windows.Forms.NotifyIcon',
  '$n.Icon = [System.Drawing.SystemIcons]::Information',
  '$n.BalloonTipIcon = [System.Windows.Forms.ToolTipIcon]::Info',
  '$n.BalloonTipTitle = $env:ANY_GATEWAY_NOTIFY_TITLE',
  '$n.BalloonTipText = $env:ANY_GATEWAY_NOTIFY_BODY',
  '$n.Visible = $true',
  '$n.ShowBalloonTip(8000)',
  'Start-Sleep -Milliseconds 8500',
  '$n.Dispose()',
].join('; ');

/**
 * 异步发送系统桌面气泡通知（目前支持 Windows）。
 * 纯提醒用途：不阻塞事件循环，失败时静默忽略，不影响请求转发。
 */
function notifyDesktop(title, message, options = {}) {
  const platform = options.platform || process.platform;
  if (platform !== 'win32') return false;
  const spawnFn = options.spawnFn || spawn;
  try {
    const child = spawnFn(
      'powershell.exe',
      ['-NoProfile', '-NonInteractive', '-WindowStyle', 'Hidden', '-Command', WIN_BALLOON_SCRIPT],
      {
        stdio: 'ignore',
        windowsHide: true,
        env: {
          ...process.env,
          ANY_GATEWAY_NOTIFY_TITLE: String(title || 'Any Gateway').slice(0, 64),
          ANY_GATEWAY_NOTIFY_BODY: String(message || '').slice(0, 256),
        },
      }
    );
    if (child && typeof child.on === 'function') child.on('error', () => {});
    if (child && typeof child.unref === 'function') child.unref();
    return true;
  } catch {
    return false;
  }
}

module.exports = { notifyDesktop, WIN_BALLOON_SCRIPT };
