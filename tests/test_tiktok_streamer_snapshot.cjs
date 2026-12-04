const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const test = require('node:test');
const html = fs.readFileSync(path.join(__dirname, '../app/templates/tiktok_streamer.html'), 'utf8');

test('poll snapshots replace corrections and retain cancellation requests without repeated alerts', () => {
    const alerts = [];
    const context = vm.createContext({
        _orders: [{tiktok_order_id: '1', total_price: 25}], window: {},
        renderAll() {}, playAlertSound() {}, showRefundToast(order) { alerts.push(order); },
    });
    for (const [start, end] of [
        ['var REFUND_STATUSES', 'function thumbHTML'],
        ['function applyOrderSnapshot', 'async function pollOrders'],
    ]) {
        vm.runInContext(html.slice(html.indexOf(start), html.indexOf(end, html.indexOf(start))), context);
    }
    context.applyOrderSnapshot([{tiktok_order_id: '1', total_price: 40}]);
    assert.equal(context._orders[0].total_price, 40);
    const pending = [{tiktok_order_id: '1', financial_status: 'paid', order_status: 'cancel_requested'}];
    context.applyOrderSnapshot(pending);
    context.applyOrderSnapshot(pending);
    assert.equal(context.refundLabel(context._orders[0]), 'CANCELLATION REQUESTED');
    assert.equal(alerts.length, 1);
});
