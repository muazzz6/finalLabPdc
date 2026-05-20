const fs = require('fs');
const path = require('path');

const envPath = path.join(__dirname, '..', '.env');
const tenantPath = path.join(__dirname, '..', 'tenant.config.json');

const env = fs.existsSync(envPath) ? fs.readFileSync(envPath, 'utf-8') : '';
const tenant = fs.existsSync(tenantPath)
  ? JSON.parse(fs.readFileSync(tenantPath, 'utf-8'))
  : { app_id: 'unknown' };

console.log(`Starting ${tenant.app_id}`);
console.log(env);
