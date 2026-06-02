'use strict';
const selfsigned = require('selfsigned');
const fs = require('fs');
const path = require('path');

const attrs = [
    { name: 'commonName',       value: 'localhost' },
    { name: 'countryName',      value: 'UA' },
    { name: 'organizationName', value: 'KPI Lab4' },
];

const opts = {
    keySize: 2048,
    days:    365,
    algorithm: 'sha256',
    extensions: [{
        name: 'subjectAltName',
        altNames: [{ type: 2, value: 'localhost' }],
    }],
};

const pems = selfsigned.generate(attrs, opts);

fs.writeFileSync(path.join(__dirname, 'cert.pem'), pems.cert);
fs.writeFileSync(path.join(__dirname, 'key.pem'),  pems.private);

const nginxDir = path.join(__dirname, 'nginx');
if (!fs.existsSync(nginxDir)) fs.mkdirSync(nginxDir, { recursive: true });
fs.writeFileSync(path.join(nginxDir, 'cert.pem'), pems.cert);
fs.writeFileSync(path.join(nginxDir, 'key.pem'),  pems.private);

console.log('Generated cert.pem and key.pem (app + nginx)');
