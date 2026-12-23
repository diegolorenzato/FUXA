const { expect } = require('chai');
const http = require('http');

describe('InfluxDB 2 samples', () => {
    let server, storage, writes, queries, status;
    const noop = () => {};
    const tag = (id, value, extra) => ({ id, name: id, type: 'number', value, timestamp: 1700000000400, daq: { enabled: true }, ...extra });
    const waitFor = async condition => {
        for (let i = 0; i < 100 && !condition(); i++) {
            await new Promise(resolve => setTimeout(resolve, 50));
        }
    };

    beforeEach(async () => {
        writes = [];
        queries = [];
        status = 204;
        server = http.createServer((req, res) => {
            const parts = [];
            req.on('data', part => parts.push(part));
            req.on('end', () => {
                let body = Buffer.concat(parts);
                if (req.headers['content-encoding'] === 'gzip') {
                    body = require('zlib').gunzipSync(body);
                }
                (req.url.includes('/write') ? writes : queries).push(body.toString());
                res.statusCode = req.url.includes('/write') ? status : 200;
                res.end();
            });
        });
        await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
        storage = require('../../runtime/storage/influxdb').create({
            daqstore: {
                type: 'influxDB', roundToSeconds: true, url: `http://127.0.0.1:${server.address().port}`,
                organization: 'org', bucket: 'bucket', credentials: { token: 'token' }
            }
        }, { info: noop, warn: noop, error: noop });
    });

    afterEach(async () => {
        status = 204;
        await storage.close();
        await new Promise(resolve => server.close(resolve));
    });

    it('skips tags without a value and keeps the others', async () => {
        storage.addDaqValues({ a: tag('a', null), b: tag('b', ''), c: tag('c', 'n/a'), d: tag('d', NaN), e: tag('e', 12.5), f: tag('f', '7') });
        await waitFor(() => writes.length);
        expect(writes.join('\n').split('\n').map(line => line.split(',')[0])).to.deep.equal(['e', 'f']);
    });

    it('rounds the timestamp to the second when configured', async () => {
        storage.addDaqValues({ a: tag('a', 1) });
        await waitFor(() => writes.length);
        expect(writes[0]).to.match(/ 1700000000000$/);
    });

    it('writes the samples again after the database returns', async function () {
        this.timeout(30000);
        status = 503;
        storage.addDaqValues({ a: tag('a', 5) });
        await waitFor(() => writes.length);
        status = 204;
        for (let i = 0; i < 5 && writes.length < 2; i++) {
            await waitFor(() => writes.length >= 2);
        }
        expect(writes[1]).to.equal(writes[0]);
    });

    it('averages only the long ranges', async () => {
        const day = 24 * 60 * 60 * 1000;
        await storage.getDaqValue('a', 0, day);
        await storage.getDaqValue('a', 0, 40 * day);
        expect(queries[0]).not.to.contain('aggregateWindow');
        expect(queries[1]).to.contain('aggregateWindow(every: 864s, fn: mean');
    });
});
