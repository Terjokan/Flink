package org.flink.app

import android.app.Activity
import android.app.PendingIntent
import android.content.Intent
import android.content.pm.PackageInstaller
import android.net.Uri
import android.os.Build
import android.webkit.MimeTypeMap
import androidx.core.content.FileProvider
import app.tauri.annotation.Command
import app.tauri.annotation.InvokeArg
import app.tauri.annotation.TauriPlugin
import app.tauri.plugin.Invoke
import app.tauri.plugin.JSObject
import app.tauri.plugin.Plugin
import java.io.File
import kotlin.concurrent.thread

@InvokeArg
class Target {
  lateinit var target: String
}

/** What only Android can do. Called by the Rust core; the web view has no permission for it. */
@TauriPlugin
class DevicePlugin(private val activity: Activity) : Plugin(activity) {
  /** The installed APK, to pass it on to friends who need the update. */
  @Command
  fun program(invoke: Invoke) {
    invoke.resolve(JSObject().put("path", activity.applicationInfo.sourceDir))
  }

  @Command
  fun openUrl(invoke: Invoke) {
    start(invoke, Intent(Intent.ACTION_VIEW, Uri.parse(invoke.parseArgs(Target::class.java).target)))
  }

  @Command
  fun openFile(invoke: Invoke) {
    try {
      val file = File(invoke.parseArgs(Target::class.java).target)
      val uri = FileProvider.getUriForFile(activity, activity.packageName + ".fileprovider", file)
      val type = MimeTypeMap.getSingleton().getMimeTypeFromExtension(file.extension.lowercase())
      val view = Intent(Intent.ACTION_VIEW)
        .setDataAndType(uri, type ?: "application/octet-stream")
        .addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION)
      // The person chooses: an app that shows the file, or one that saves it elsewhere.
      start(invoke, Intent.createChooser(view, file.name))
    } catch (e: Exception) {
      invoke.reject("cannot open the file")
    }
  }

  private fun start(invoke: Invoke, intent: Intent) {
    try {
      activity.startActivity(intent)
      invoke.resolve()
    } catch (e: Exception) {
      invoke.reject("no app can open this")
    }
  }

  /**
   * Hands an APK to Android. The core has checked its signatures and hashes; Android checks
   * that it is signed with the same key as this app. The first time Android asks the person.
   */
  @Command
  fun install(invoke: Invoke) {
    val apk = File(invoke.parseArgs(Target::class.java).target)
    thread {
      try {
        val installer = activity.packageManager.packageInstaller
        val params = PackageInstaller.SessionParams(PackageInstaller.SessionParams.MODE_FULL_INSTALL)
        params.setAppPackageName(activity.packageName)
        params.setSize(apk.length())
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
          params.setRequireUserAction(PackageInstaller.SessionParams.USER_ACTION_NOT_REQUIRED)
        }
        installer.openSession(installer.createSession(params)).use { session ->
          session.openWrite("flink.apk", 0, apk.length()).use { out ->
            apk.inputStream().use { it.copyTo(out) }
            session.fsync(out)
          }
          val answer = Intent(activity, InstallReceiver::class.java).setPackage(activity.packageName)
          val mutable = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) PendingIntent.FLAG_MUTABLE else 0
          val pending = PendingIntent.getBroadcast(activity, 0, answer, PendingIntent.FLAG_UPDATE_CURRENT or mutable)
          session.commit(pending.intentSender)
        }
        invoke.resolve()
      } catch (e: Exception) {
        invoke.reject("cannot install")
      }
    }
  }
}
