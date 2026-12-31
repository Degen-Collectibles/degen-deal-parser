import { Capacitor, CapacitorHttp, registerPlugin } from '@capacitor/core'
import { PushNotifications } from '@capacitor/push-notifications'
import { App } from '@capacitor/app'
import { Share } from '@capacitor/share'

const OpsTools = registerPlugin('OpsTools')
const origin = 'https://ops.degencollectibles.com'
let csrf = '',
  busy = false
// The Team session cookie is refreshed on responses, including reads.
// Serialize responses so an older cookie cannot undo a newer logout.
let requests = Promise.resolve()
export function call(route, body) {
  const response = requests.then(() => request(route, body))
  requests = response.catch(() => {})
  return response
}
async function request(route, body) {
  const write = body !== undefined
  const path = '/team/mobile/v1/' + route
  const headers = {
    Accept: 'application/json',
    ...(write ? { 'Content-Type': 'application/json', 'X-CSRF-Token': csrf } : {}),
  }
  const method = write ? 'POST' : 'GET'
  let status, data
  try {
    if (__MODE__ === 'integration') {
      const r = await fetch(path, {
        method,
        headers,
        cache: 'no-store',
        redirect: 'error',
        body: write ? JSON.stringify(body) : undefined,
        signal: AbortSignal.timeout(16000),
      })
      status = r.status
      data = await r.json()
    } else if (__MODE__ === 'staff' && Capacitor.isNativePlatform()) {
      const r = await CapacitorHttp.request({
        method,
        headers,
        url: origin + path,
        ...(write ? { data: body } : {}),
        responseType: 'json',
        disableRedirects: true,
        connectTimeout: 10000,
        readTimeout: 16000,
      })
      status = r.status
      data = r.data
    } else throw Error()
  } catch {
    throw Error(
      write
        ? 'Could not confirm. Refresh before trying again.'
        : 'Can’t connect. Check your connection and retry.',
    )
  }
  if (data?.csrf) csrf = data.csrf
  if (route === 'pilot/opened' && status === 404) throw Error('Test is no longer available.')
  if (status === 401) throw Error(route === 'login' ? 'Check your username and password.' : 'Sign in again.')
  if (status === 403)
    throw Error(data?.detail === 'csrf_invalid' ? 'Sign in again.' : 'Access is unavailable.')
  if (status === 409 && (route === 'pilot/status' || route === 'pilot/test'))
    throw Object.assign(Error('Please renew notifications.'), { renewPhone: true })
  if (status === 429) throw Error('Too many attempts. Please wait up to 15 minutes.')
  if (status < 200 || status >= 300 || !data?.ok)
    throw Error(
      typeof data?.detail === 'string' && status < 500 ? data.detail : 'Could not complete this action.',
    )
  return data
}
export function site(path) {
  const url = new URL(path, origin)
  if (url.origin !== origin || url.username || url.password) throw Error('Unknown destination.')
  if (__MODE__ === 'integration') {
    // The test harness serves the actual Ops routes and bundled shell on a single local origin.
    return new Promise((resolve) => {
      const modal = document.createElement('dialog')
      modal.className = 'test-view ' + document.documentElement.dataset.mode
      const frame = document.createElement('iframe')
      frame.title = 'Degen Ops'
      frame.src = url.pathname + url.search + url.hash
      const done = document.createElement('button')
      done.innerText = 'Done'
      done.onclick = () => modal.close()
      modal.onclose = () => {
        modal.remove()
        resolve()
      }
      modal.append(done, frame)
      document.body.append(modal)
      modal.showModal()
    })
  }
  if (__MODE__ !== 'staff' || !Capacitor.isNativePlatform()) throw Error('Open this tool from the staff app.')
  return OpsTools.open({ url: url.href, light: document.documentElement.dataset.mode === 'c' })
}
export const installLink = origin + '/team/app'
export async function shareInstall() {
  const options = {
    title: 'Degen Ops',
    text: 'Install Degen Ops with the same username and password you use on the Team website.',
    url: installLink,
    dialogTitle: 'Share Degen Ops',
  }
  if (__MODE__ === 'integration') return navigator.share(options)
  if (!Capacitor.isNativePlatform()) throw Error('Open this on your phone.')
  await Share.share(options)
}

export async function listen({ open, resume, back, fail, registered }) {
  const handleAction = (e) => {
    if (e.actionId === 'tap') open(e.notification.data?.screen, e.notification.data?.pilotReceipt)
  }
  if (__MODE__ === 'integration') {
    window.addEventListener('ops-integration-push', (e) => handleAction(e.detail))
    return
  }
  if (!Capacitor.isNativePlatform()) return
  await App.addListener('backButton', back)
  await App.addListener('resume', resume)
  await PushNotifications.addListener('pushNotificationReceived', resume)
  await PushNotifications.addListener('pushNotificationActionPerformed', handleAction)
  await PushNotifications.addListener('registrationError', () => {
    busy = false
    fail('Push setup failed. Your inbox still works.')
  })
  await PushNotifications.addListener('registration', async ({ value }) => {
    busy = false
    try {
      await registered(value, Capacitor.getPlatform())
    } catch (e) {
      fail(e.message)
    }
  })
}
export async function phonePermission() {
  if (__MODE__ === 'integration' || __DEMO__) return 'granted'
  try {
    return (await PushNotifications.checkPermissions()).receive
  } catch {
    return 'unknown'
  }
}
export function noteTap() {
  if (Capacitor.isNativePlatform()) OpsTools.pendingAlert().catch(() => {})
}
export async function register(ask) {
  if (!Capacitor.isNativePlatform()) throw Error('Push needs a phone build.')
  if (busy) return
  const p = ask ? await PushNotifications.requestPermissions() : await PushNotifications.checkPermissions()
  if (p.receive !== 'granted') {
    if (ask) throw Error('Enable notifications in phone settings.')
    return
  }
  busy = true
  try {
    await PushNotifications.register()
  } catch (e) {
    busy = false
    throw e
  }
  setTimeout(() => {
    busy = false
  }, 20000)
}
export async function unregister() {
  if (Capacitor.isNativePlatform()) await PushNotifications.unregister()
}
