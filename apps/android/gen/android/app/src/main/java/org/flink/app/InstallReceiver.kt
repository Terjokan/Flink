package org.flink.app

import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.content.pm.PackageInstaller
import android.util.Log

/** Android's answer to an installation: shows its question when it has one. */
class InstallReceiver : BroadcastReceiver() {
  override fun onReceive(context: Context, intent: Intent) {
    val status = intent.getIntExtra(PackageInstaller.EXTRA_STATUS, PackageInstaller.STATUS_FAILURE)
    if (status == PackageInstaller.STATUS_PENDING_USER_ACTION) {
      @Suppress("DEPRECATION")
      val question = intent.getParcelableExtra<Intent>(Intent.EXTRA_INTENT) ?: return
      context.startActivity(question.addFlags(Intent.FLAG_ACTIVITY_NEW_TASK))
    } else if (status != PackageInstaller.STATUS_SUCCESS) {
      Log.w("Flink", "update not installed: " + intent.getStringExtra(PackageInstaller.EXTRA_STATUS_MESSAGE))
    }
  }
}
