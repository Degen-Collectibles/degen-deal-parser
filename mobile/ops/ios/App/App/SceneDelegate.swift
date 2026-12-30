import UIKit
import UserNotifications
import Capacitor

class SceneDelegate: UIResponder, UIWindowSceneDelegate {
    var window: UIWindow?

    func scene(_ scene: UIScene, willConnectTo session: UISceneSession, options connectionOptions: UIScene.ConnectionOptions) {
        guard let windowScene = scene as? UIWindowScene else { return }

        window = UIWindow(windowScene: windowScene)
        let controller = OpsBridgeController()
        window?.rootViewController = controller
        window?.makeKeyAndVisible()

        // During a cold launch UIKit may deliver the tap with the new scene.
        // The Capacitor handler retains it until the bundled JS has registered.
        if let response = connectionOptions.notificationResponse,
           response.notification.request.trigger is UNPushNotificationTrigger {
            controller.loadViewIfNeeded()
            controller.bridge?.notificationRouter.pushNotificationHandler?.didReceive(response: response)
        }

        SceneDelegateProxy.shared.scene(scene, willConnectTo: session, options: connectionOptions)
    }

    func scene(_ scene: UIScene, openURLContexts URLContexts: Set<UIOpenURLContext>) {
        SceneDelegateProxy.shared.scene(scene, openURLContexts: URLContexts)
    }

    func scene(_ scene: UIScene, continue userActivity: NSUserActivity) {
        SceneDelegateProxy.shared.scene(scene, continue: userActivity)
    }
}
