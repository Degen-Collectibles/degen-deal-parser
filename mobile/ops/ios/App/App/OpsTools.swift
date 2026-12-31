import Capacitor
import UIKit
import WebKit

final class OpsBridgeController: CAPBridgeViewController {
    private static let initializeExports: Void = OpsPage.prepareExports()

    override func capacitorDidLoad() {
        _ = Self.initializeExports
        bridge?.registerPluginInstance(OpsTools())
    }
}

@objc(OpsTools)
final class OpsTools: CAPPlugin, CAPBridgedPlugin {
    let identifier = "OpsTools"
    let jsName = "OpsTools"
    let pluginMethods: [CAPPluginMethod] = [
        CAPPluginMethod(name: "open", returnType: CAPPluginReturnPromise),
        CAPPluginMethod(name: "pendingAlert", returnType: CAPPluginReturnPromise)
    ]
    private weak var activePage: OpsPage?

    @objc func pendingAlert(_ call: CAPPluginCall) {
        DispatchQueue.main.async {
            self.activePage?.navigationItem.prompt = "Notification waiting · Tap Done to view"
            call.resolve()
        }
    }

    @objc func open(_ call: CAPPluginCall) {
        DispatchQueue.main.async {
            guard let host = self.bridge?.viewController, host.presentedViewController == nil,
                  let url = URL(string: call.getString("url") ?? ""), OpsPage.trusted(url)
            else { call.reject("Cannot open this page."); return }
            let page = OpsPage(url: url, paper: call.getBool("light") == true, onClose: { call.resolve() })
            self.activePage = page
            let nav = UINavigationController(rootViewController: page)
            nav.modalPresentationStyle = .fullScreen
            nav.overrideUserInterfaceStyle = call.getBool("light") == true ? .light : .dark
            nav.navigationBar.tintColor = nav.overrideUserInterfaceStyle == .dark
                ? UIColor(red: 1, green: 0.945, blue: 0.63, alpha: 1) : .label
            host.present(nav, animated: true)
        }
    }
}

// No user scripts, message handlers or Capacitor bridge on network pages.
private final class OpsPage: UIViewController, WKNavigationDelegate, WKUIDelegate, WKDownloadDelegate {
    let url: URL
    let onClose: () -> Void
    let web: WKWebView
    private var closing = false
    private var exports: [ObjectIdentifier: URL] = [:]
    private var activeDownloads: [ObjectIdentifier: WKDownload] = [:]
    private var readyFiles: [URL] = []
    private static let exportRoot = FileManager.default.temporaryDirectory
        .appendingPathComponent("DegenOpsExports", isDirectory: true)

    // Only remove this app's previous temporary exports on cold launch.
    static func prepareExports() {
        let manager = FileManager.default
        let root = exportRoot
        do {
            try manager.createDirectory(at: root, withIntermediateDirectories: true)
            for file in try manager.contentsOfDirectory(at: root, includingPropertiesForKeys: nil)
                where file.deletingLastPathComponent().standardizedFileURL.path == root.standardizedFileURL.path &&
                UUID(uuidString: String(file.lastPathComponent.prefix(36))) != nil {
                try? manager.removeItem(at: file)
            }
        } catch {
            NSLog("Degen Ops could not prepare the export directory")
        }
    }
    private var sharing = false
    private var sharingFile: URL?
    private var waitingToShare = false

    private func discardExports() {
        for (id, download) in activeDownloads {
            let file = exports[id]
            download.cancel { _ in
                if let file = file { try? FileManager.default.removeItem(at: file) }
            }
        }
        activeDownloads.removeAll()
        if let file = sharingFile { try? FileManager.default.removeItem(at: file) }
        sharingFile = nil
        for file in readyFiles { try? FileManager.default.removeItem(at: file) }
        exports.removeAll()
        readyFiles.removeAll()
    }

    deinit { discardExports() }

    static func trusted(_ url: URL?) -> Bool {
        guard let url = url else { return false }
        return url.scheme == "https" && url.host == "ops.degencollectibles.com" &&
            url.port == nil && url.user == nil && url.password == nil
    }

    init(url: URL, paper: Bool, onClose: @escaping () -> Void) {
        self.url = url
        self.onClose = onClose
        let config = WKWebViewConfiguration()
        config.websiteDataStore = .nonPersistent()
        config.applicationNameForUserAgent = paper ? "DegenOpsMobile/4 OpsPaper/1" : "DegenOpsMobile/4"
        config.allowsInlineMediaPlayback = true
        web = WKWebView(frame: .zero, configuration: config)
        super.init(nibName: nil, bundle: nil)
    }

    required init?(coder: NSCoder) { fatalError("Use init(url:onClose:)") }

    override func viewDidLoad() {
        super.viewDidLoad()
        title = "Degen Ops"
        navigationItem.leftBarButtonItem = UIBarButtonItem(title: "Back", style: .plain, target: self, action: #selector(back))
        navigationItem.rightBarButtonItem = UIBarButtonItem(barButtonSystemItem: .done, target: self, action: #selector(closePage))
        view.backgroundColor = .systemBackground
        web.navigationDelegate = self
        web.uiDelegate = self
        web.allowsBackForwardNavigationGestures = true
        web.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(web)
        NSLayoutConstraint.activate([
            web.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            web.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            web.topAnchor.constraint(equalTo: view.safeAreaLayoutGuide.topAnchor),
            web.bottomAnchor.constraint(equalTo: view.bottomAnchor)
        ])
        let store = web.configuration.websiteDataStore.httpCookieStore
        let pending = DispatchGroup()
        for cookie in HTTPCookieStorage.shared.cookies(for: url) ?? [] where cookie.isHTTPOnly {
            pending.enter()
            store.setCookie(cookie) { pending.leave() }
        }
        pending.notify(queue: .main) { [weak self] in
            guard let self = self, !self.closing else { return }
            self.web.load(URLRequest(url: self.url))
        }
    }

    @objc private func back() {
        if web.canGoBack { web.goBack() } else { closePage() }
    }

    @objc private func closePage() {
        guard !closing else { return }
        closing = true
        discardExports()
        web.stopLoading()
        // Reflect server sign-out and session rotation into the app's native HTTP client.
        web.configuration.websiteDataStore.httpCookieStore.getAllCookies { [self] cookies in
            let jar = HTTPCookieStorage.shared
            let firstParty = cookies.filter {
                $0.isHTTPOnly && ["ops.degencollectibles.com", ".ops.degencollectibles.com",
                                  "degencollectibles.com", ".degencollectibles.com"].contains($0.domain)
            }
            for old in jar.cookies(for: url) ?? [] where old.isHTTPOnly && old.path == "/" {
                if !firstParty.contains(where: { $0.name == old.name && $0.path == old.path }) {
                    jar.deleteCookie(old)
                }
            }
            jar.setCookies(firstParty, for: url, mainDocumentURL: url)
            let presenter = navigationController?.presentingViewController ?? presentingViewController
            presenter?.dismiss(animated: true, completion: onClose)
        }
    }

    func webView(_ webView: WKWebView, decidePolicyFor action: WKNavigationAction,
                 decisionHandler: @escaping (WKNavigationActionPolicy) -> Void) {
        let target = action.request.url
        if action.targetFrame?.isMainFrame == false {
            decisionHandler(target?.scheme == "https" || target?.scheme == "about" ? .allow : .cancel)
        } else if Self.trusted(target) {
            if action.targetFrame == nil {
                decisionHandler(.cancel)
                webView.load(action.request)
            } else {
                decisionHandler(action.shouldPerformDownload ? .download : .allow)
            }
        } else if target?.scheme == "blob" && Self.trusted(webView.url) && action.shouldPerformDownload {
            decisionHandler(.download)
        } else {
            decisionHandler(.cancel)
            if let dest = target, dest.scheme == "https", dest.user == nil, let host = dest.host {
                let dialog = UIAlertController(title: "Open \(host) in your browser?", message: nil, preferredStyle: .alert)
                dialog.addAction(UIAlertAction(title: "Cancel", style: .cancel))
                dialog.addAction(UIAlertAction(title: "Open", style: .default) { _ in UIApplication.shared.open(dest) })
                present(dialog, animated: true)
            } else { alert("This link needs the desktop site.") }
        }
    }

    func webView(_ webView: WKWebView, decidePolicyFor response: WKNavigationResponse,
                 decisionHandler: @escaping (WKNavigationResponsePolicy) -> Void) {
        let disposition = (response.response as? HTTPURLResponse)?.value(forHTTPHeaderField: "Content-Disposition")
        if response.isForMainFrame && !Self.trusted(response.response.url) {
            decisionHandler(.cancel)
        } else {
            decisionHandler(!response.canShowMIMEType || disposition?.lowercased().hasPrefix("attachment") == true ? .download : .allow)
        }
    }

    func webView(_ webView: WKWebView, requestMediaCapturePermissionFor origin: WKSecurityOrigin,
                 initiatedByFrame frame: WKFrameInfo, type: WKMediaCaptureType,
                 decisionHandler: @escaping (WKPermissionDecision) -> Void) {
        let safe = frame.isMainFrame && Self.trusted(webView.url) && origin.host == "ops.degencollectibles.com"
        decisionHandler(safe && type == .camera ? .prompt : .deny)
    }

    private func alert(_ message: String, then done: @escaping () -> Void = {}) {
        guard presentedViewController == nil && !closing else { done(); return }
        let dialog = UIAlertController(title: "Degen Ops", message: message, preferredStyle: .alert)
        dialog.addAction(UIAlertAction(title: "OK", style: .default) { _ in done() })
        present(dialog, animated: true)
    }

    func webView(_ webView: WKWebView, didFailProvisionalNavigation navigation: WKNavigation!, withError error: Error) {
        let failure = error as NSError
        // Switching a navigation to WKDownload can interrupt the provisional load.
        if failure.domain == NSURLErrorDomain && failure.code == NSURLErrorCancelled { return }
        if failure.domain == "WebKitErrorDomain" && failure.code == 102 { return }
        alert("Could not open this page. Check your connection and try again.")
    }

    func webViewWebContentProcessDidTerminate(_ webView: WKWebView) {
        guard !closing else { return }
        alert("This page needs to reload. Check for unsaved work before retrying any action.") { [weak self] in
            guard let self = self, !self.closing else { return }
            self.web.load(URLRequest(url: self.url))
        }
    }

    func webView(_ webView: WKWebView, runJavaScriptAlertPanelWithMessage message: String,
                 initiatedByFrame frame: WKFrameInfo, completionHandler: @escaping () -> Void) {
        alert(message, then: completionHandler)
    }

    func webView(_ webView: WKWebView, runJavaScriptConfirmPanelWithMessage message: String,
                 initiatedByFrame frame: WKFrameInfo, completionHandler: @escaping (Bool) -> Void) {
        guard presentedViewController == nil && !closing else { completionHandler(false); return }
        let dialog = UIAlertController(title: "Degen Ops", message: message, preferredStyle: .alert)
        dialog.addAction(UIAlertAction(title: "Cancel", style: .cancel) { _ in completionHandler(false) })
        dialog.addAction(UIAlertAction(title: "OK", style: .default) { _ in completionHandler(true) })
        present(dialog, animated: true)
    }

    func webView(_ webView: WKWebView, runJavaScriptTextInputPanelWithPrompt prompt: String,
                 defaultText: String?, initiatedByFrame frame: WKFrameInfo,
                 completionHandler: @escaping (String?) -> Void) {
        guard presentedViewController == nil && !closing else { completionHandler(nil); return }
        let dialog = UIAlertController(title: "Degen Ops", message: prompt, preferredStyle: .alert)
        dialog.addTextField { $0.text = defaultText }
        dialog.addAction(UIAlertAction(title: "Cancel", style: .cancel) { _ in completionHandler(nil) })
        dialog.addAction(UIAlertAction(title: "OK", style: .default) { [weak dialog] _ in
            completionHandler(dialog?.textFields?.first?.text)
        })
        present(dialog, animated: true)
    }

    func webView(_ webView: WKWebView, navigationResponse: WKNavigationResponse, didBecome download: WKDownload) {
        download.delegate = self
    }

    func webView(_ webView: WKWebView, navigationAction: WKNavigationAction, didBecome download: WKDownload) {
        download.delegate = self
    }

    func download(_ download: WKDownload, decideDestinationUsing response: URLResponse,
                  suggestedFilename: String, completionHandler: @escaping (URL?) -> Void) {
        guard !closing, Self.trusted(response.url) || (response.url?.scheme == "blob" && Self.trusted(web.url)) else {
            completionHandler(nil)
            return
        }
        activeDownloads[ObjectIdentifier(download)] = download
        let dest = Self.exportRoot.appendingPathComponent(
            UUID().uuidString + "-" + (suggestedFilename as NSString).lastPathComponent)
        exports[ObjectIdentifier(download)] = dest
        completionHandler(dest)
    }

    func downloadDidFinish(_ download: WKDownload) {
        activeDownloads.removeValue(forKey: ObjectIdentifier(download))
        guard let file = exports.removeValue(forKey: ObjectIdentifier(download)) else { return }
        guard !closing else {
            try? FileManager.default.removeItem(at: file)
            return
        }
        readyFiles.append(file)
        presentNextExport()
    }

    private func presentNextExport() {
        guard !closing, !readyFiles.isEmpty, !sharing, !waitingToShare else { return }
        guard viewIfLoaded?.window != nil, presentedViewController == nil,
              navigationController?.presentedViewController == nil, transitionCoordinator == nil,
              view.window?.windowScene?.activationState == .foregroundActive else {
            waitingToShare = true
            DispatchQueue.main.asyncAfter(deadline: .now() + 0.35) { [weak self] in
                self?.waitingToShare = false
                self?.presentNextExport()
            }
            return
        }
        sharing = true
        let file = readyFiles.removeFirst()
        let share = UIActivityViewController(activityItems: [file], applicationActivities: nil)
        share.popoverPresentationController?.barButtonItem = navigationItem.rightBarButtonItem
        sharingFile = file
        share.completionWithItemsHandler = { [weak self, weak share] _, _, _, error in
            DispatchQueue.main.async {
                self?.finishSharing(share, file: file, failed: error != nil)
            }
        }
        present(share, animated: true)
        if share.presentingViewController == nil {
            finishSharing(nil, file: file, failed: true)
        }
    }

    private func finishSharing(_ sheet: UIActivityViewController?, file: URL, failed: Bool) {
        guard sharingFile == file else { return }
        // A cancelled activity can return to the same chooser. Keep its
        // file until the chooser actually leaves the presentation stack.
        if let sheet = sheet, sheet.presentingViewController != nil {
            DispatchQueue.main.asyncAfter(deadline: .now() + 0.35) { [weak self, weak sheet] in
                self?.finishSharing(sheet, file: file, failed: failed)
            }
            return
        }
        try? FileManager.default.removeItem(at: file)
        sharingFile = nil
        sharing = false
        if failed { alert("Export failed. Try again.") }
        presentNextExport()
    }

    func download(_ download: WKDownload, didFailWithError error: Error, resumeData: Data?) {
        activeDownloads.removeValue(forKey: ObjectIdentifier(download))
        if let file = exports.removeValue(forKey: ObjectIdentifier(download)) {
            try? FileManager.default.removeItem(at: file)
        }
        alert("Export failed. Try again.")
    }
}
