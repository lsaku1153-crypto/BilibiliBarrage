const fs = require('fs');
const path = 'D:/nodejs/project/Bilibili/frontend/src/views/opinion/OfflineReport.vue';
let c = fs.readFileSync(path, 'utf8');

const old = '<el-table-column prop="dpm_avg" label="平均DPM" width="90" />';
const rep1 = '<el-table-column prop="danmaku_count" label="弹幕" width="70" />';
c = c.replace(old, rep1);

const old2 = '<el-table-column prop="sentiment_ratio" label="正向率" width="80">';
const rep2 = '<el-table-column prop="positive_ratio" label="正向率" width="75">';
c = c.replace(old2, rep2);

const old3 = '(row.sentiment_ratio||0) > 0.5';
const rep3 = '(row.positive_ratio||0) > 0.5';
c = c.replaceAll(old3, rep3);

const old4 = '(row.sentiment_ratio || 0)';
const rep4 = '(row.positive_ratio || 0)';
c = c.replaceAll(old4, rep4);

fs.writeFileSync(path, c, 'utf8');
console.log(c.includes('positive_ratio') ? 'OK' : 'FAIL');
