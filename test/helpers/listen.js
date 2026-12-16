'use strict';

const { randomInt } = require('node:crypto');

// Some OS-assigned ports (such as 1723 and 6666) are rejected by fetch before
// connecting. Keep HTTP fixtures above that range and retry occupied ports.
async function listen(server) {
  let lastError;
  for (let i = 0; i < 20; i++) {
    try {
      await new Promise((resolve, reject) => {
        const onError = (err) => { server.removeListener('listening', onListening); reject(err); };
        const onListening = () => { server.removeListener('error', onError); resolve(); };
        server.once('error', onError);
        server.once('listening', onListening);
        server.listen(randomInt(20000, 60000), '127.0.0.1');
      });
      return server.address().port;
    } catch (err) {
      if (!['EADDRINUSE', 'EACCES'].includes(err.code)) throw err;
      lastError = err;
    }
  }
  throw lastError;
}

module.exports = { listen };
