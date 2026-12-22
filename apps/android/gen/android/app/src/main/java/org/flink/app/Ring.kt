package org.flink.app

import android.Manifest
import android.app.ActivityManager
import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.app.job.JobInfo
import android.app.job.JobParameters
import android.app.job.JobScheduler
import android.app.job.JobService
import android.content.BroadcastReceiver
import android.content.ComponentName
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.content.pm.ServiceInfo
import android.os.Build
import android.os.IBinder
import android.util.Log
import java.io.File
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.concurrent.thread

private const val MESSAGES = "messages"
private const val CONNECTED = "connected"
private const val CONNECTED_ID = 1
private const val JOB_ID = 1
private const val PERIOD_MS = 15 * 60 * 1000L
private const val LOOK_SECONDS = 25
private const val HOUR_SECONDS = 3600
private const val PAUSE_MS = 5000L

/**
 * Looks for new messages while the app is closed (D-081). Runs in the process `:watch`: it
 * learns only that something came, never from whom, and has no key.
 */
object Ring {
  const val OFF = "0"
  const val NOW_AND_THEN = "1"
  const val ALWAYS = "2"

  external fun check(context: Context, data: String, seconds: Int): Boolean
  external fun stop()

  /** Written by the core only while notifications are wanted. */
  fun wanted(data: String) = File(data, "background.json").exists()

  /** Sets up the way chosen in the settings. */
  fun plan(context: Context, mode: String) {
    val jobs = context.getSystemService(JobScheduler::class.java)
    val service = Intent(context, WatchService::class.java)
    if (mode == NOW_AND_THEN) {
      if (jobs.getPendingJob(JOB_ID) == null) {
        val job = JobInfo.Builder(JOB_ID, ComponentName(context, LookService::class.java))
          .setPeriodic(PERIOD_MS)
          .setRequiredNetworkType(JobInfo.NETWORK_TYPE_ANY)
          .setPersisted(true)
        jobs.schedule(job.build())
      }
    } else {
      jobs.cancel(JOB_ID)
    }
    if (mode == ALWAYS) {
      try {
        context.startForegroundService(service)
      } catch (e: Exception) {
        // Not allowed from the background; the next start of the app does it.
        Log.w("Flink", "watch not started", e)
      }
    } else {
      context.stopService(service)
    }
  }

  fun mayNotify(context: Context) = Build.VERSION.SDK_INT < Build.VERSION_CODES.TIRAMISU ||
    context.checkSelfPermission(Manifest.permission.POST_NOTIFICATIONS) == PackageManager.PERMISSION_GRANTED

  private fun channel(context: Context, id: String, name: Int, importance: Int): NotificationManager {
    val manager = context.getSystemService(NotificationManager::class.java)
    manager.createNotificationChannel(NotificationChannel(id, context.getString(name), importance))
    return manager
  }

  private fun builder(context: Context, channel: String, title: String, text: Int): Notification.Builder {
    val open = Intent(context, MainActivity::class.java)
    return Notification.Builder(context, channel)
      .setSmallIcon(R.drawable.ic_notification)
      .setContentTitle(title)
      .setContentText(context.getString(text))
      .setContentIntent(PendingIntent.getActivity(context, 0, open, PendingIntent.FLAG_IMMUTABLE))
  }

  /** `name`: the person or group, when the account has no password. */
  fun show(context: Context, kind: String, name: String?) {
    if (!mayNotify(context)) return
    val (plain, from) = when (kind) {
      "request" -> R.string.new_request to R.string.new_request_from
      "call" -> R.string.missed_call to R.string.missed_call_from
      else -> R.string.new_message to R.string.new_message_from
    }
    val title = if (name == null) context.getString(plain) else context.getString(from, name)
    val note = builder(context, MESSAGES, title, R.string.open_to_see)
      .setAutoCancel(true)
      .setVisibility(Notification.VISIBILITY_PRIVATE)
      .setPublicVersion(builder(context, MESSAGES, context.getString(plain), R.string.open_to_see).build())
    channel(context, MESSAGES, R.string.channel_messages, NotificationManager.IMPORTANCE_HIGH)
      .notify(kind, 0, note.build())
  }

  /** The app is open: what waited is seen now. */
  fun clear(context: Context) {
    val manager = context.getSystemService(NotificationManager::class.java)
    for (kind in listOf("message", "request", "call")) manager.cancel(kind, 0)
  }

  fun connected(context: Context): Notification {
    channel(context, CONNECTED, R.string.channel_connected, NotificationManager.IMPORTANCE_MIN)
    return builder(context, CONNECTED, context.getString(R.string.connected), R.string.connected_text)
      .setOngoing(true)
      .build()
  }

  /** While the app is on the screen it needs no notification. */
  fun isOpen(context: Context) = context.getSystemService(ActivityManager::class.java)
    .runningAppProcesses.orEmpty()
    .any { it.processName == context.packageName && it.importance == ActivityManager.RunningAppProcessInfo.IMPORTANCE_FOREGROUND }

  fun look(context: Context, seconds: Int) {
    val data = context.dataDir.absolutePath
    if (check(context.applicationContext, data, seconds) && !isOpen(context)) show(context, "message", null)
  }
}

/** Now and then: Android calls it about every 15 minutes. */
class LookService : JobService() {
  override fun onStartJob(params: JobParameters): Boolean {
    if (!Ring.wanted(dataDir.absolutePath)) return false
    thread {
      System.loadLibrary("flink_android")
      Ring.look(this, LOOK_SECONDS)
      jobFinished(params, false)
    }
    return true
  }

  override fun onStopJob(params: JobParameters): Boolean {
    System.loadLibrary("flink_android")
    Ring.stop()
    return false
  }
}

/** Always connected. Android wants a permanent notification for that. */
class WatchService : Service() {
  private val running = AtomicBoolean(false)

  override fun onBind(intent: Intent?): IBinder? = null

  override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.UPSIDE_DOWN_CAKE) {
      startForeground(CONNECTED_ID, Ring.connected(this), ServiceInfo.FOREGROUND_SERVICE_TYPE_SPECIAL_USE)
    } else {
      startForeground(CONNECTED_ID, Ring.connected(this))
    }
    System.loadLibrary("flink_android")
    if (running.compareAndSet(false, true)) {
      thread {
        while (running.get() && Ring.wanted(dataDir.absolutePath)) {
          Ring.look(this, HOUR_SECONDS)
          Thread.sleep(PAUSE_MS)
        }
        // The account was removed, or notifications were turned off.
        if (running.getAndSet(false)) stopSelf()
      }
    }
    return START_STICKY
  }

  override fun onDestroy() {
    if (running.getAndSet(false)) Ring.stop()
    super.onDestroy()
  }
}

/** After the phone starts or the app was updated; the job survives both by itself. */
class StartReceiver : BroadcastReceiver() {
  override fun onReceive(context: Context, intent: Intent) {
    val mode = Choices.of(context).getString(Choices.MODE, Ring.OFF) ?: Ring.OFF
    if (Ring.wanted(context.dataDir.absolutePath)) Ring.plan(context, mode)
  }
}

/** What Android must know before the account is opened. */
object Choices {
  const val MODE = "background"
  const val BLOCK_CAPTURE = "block_capture"

  fun of(context: Context) = context.getSharedPreferences("choices", Context.MODE_PRIVATE)
}
