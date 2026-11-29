'use strict';

const AT_HOST = 'anyrouter.top';
const AT_BASE = 'https://' + AT_HOST + '/v1';
const hostPattern = new RegExp(AT_HOST.replaceAll('.', '\\.'), 'gi');

function publicText(text) {
  return text.replace(hostPattern, 'AT');
}

function publicBase(url) {
  return url === AT_BASE ? 'AT' : publicText(url);
}

// A Latin-1 view preserves every non-matching byte, even when UTF-8 characters span chunks.
function publicBytes(bytes) {
  const text = bytes.toString('latin1');
  const display = publicText(text);
  return text === display ? bytes : Buffer.from(display, 'latin1');
}

function streamAlias() {
  let tail = Buffer.alloc(0);
  return {
    push(chunk) {
      const bytes = tail.length ? Buffer.concat([tail, chunk]) : chunk;
      const suffix = bytes.subarray(1 - AT_HOST.length).toString('latin1').toLowerCase();
      let keep = suffix.length;
      while (keep && !AT_HOST.startsWith(suffix.slice(-keep))) keep--;
      const cut = bytes.length - keep;
      tail = Buffer.from(bytes.subarray(cut));
      return publicBytes(bytes.subarray(0, cut));
    },
    finish() { return tail; },
  };
}

module.exports = { AT_BASE, publicBase, publicText, publicBytes, streamAlias };
