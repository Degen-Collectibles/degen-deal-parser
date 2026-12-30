// Check the committed artwork without overwriting the approved icon.
import { readFile } from 'node:fs/promises'
import assert from 'node:assert/strict'

const assets = 'ios/App/App/Assets.xcassets'
const android = 'android/app/src/main/res'
async function checkPng(path, size, colorType = 2) {
  const bytes = await readFile(path)
  assert.equal(bytes.toString('hex', 0, 8), '89504e470d0a1a0a', path)
  assert.equal(bytes.readUInt32BE(16), size, path)
  assert.equal(bytes.readUInt32BE(20), size, path)
  assert.equal(bytes[25], colorType, path + ' has the wrong PNG color type')
}
await checkPng(assets + '/AppIcon.appiconset/Ops.png', 1024)
await checkPng(assets + '/Splash.imageset/Ops.png', 1600)
await checkPng(android + '/drawable-xxxhdpi/ops_foreground.png', 432)
await checkPng('ops-badge.png', 144)
for (const [density, size] of Object.entries({ mdpi: 48, hdpi: 72, xhdpi: 96, xxhdpi: 144, xxxhdpi: 192 })) {
  // Legacy launcher sizes include an inset transparent margin.
  await checkPng(android + '/mipmap-' + density + '/ops_launcher.png', size, 6)
}
const manifest = await readFile('android/app/src/main/AndroidManifest.xml', 'utf8')
assert.ok(manifest.includes('android:icon="@mipmap/ops_launcher"'))
const adaptive = await readFile(android + '/mipmap-anydpi-v26/ops_launcher.xml', 'utf8')
assert.ok(adaptive.includes('@drawable/ops_foreground'))
assert.ok(adaptive.includes('@drawable/ops_mark'))
console.log('Verified Degen Ops iOS, Android and in-app brand assets.')
