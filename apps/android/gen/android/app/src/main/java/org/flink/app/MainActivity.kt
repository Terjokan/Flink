package org.flink.app

import android.os.Build
import android.os.Bundle
import android.view.View
import android.view.WindowManager
import androidx.activity.SystemBarStyle
import androidx.activity.enableEdgeToEdge
import androidx.core.view.ViewCompat
import androidx.core.view.WindowInsetsCompat

private const val BACKGROUND = 0xFF24262F.toInt()

class MainActivity : TauriActivity() {
  /** Screenshots, recordings and shared screens show nothing. On until the settings say no. */
  fun blockCapture(on: Boolean) {
    if (on) window.addFlags(WindowManager.LayoutParams.FLAG_SECURE)
    else window.clearFlags(WindowManager.LayoutParams.FLAG_SECURE)
  }

  override fun onResume() {
    super.onResume()
    Ring.clear(this)
  }

  override fun onCreate(savedInstanceState: Bundle?) {
    // The bars of the system lie on the dark background of the app, so their icons are light.
    enableEdgeToEdge(SystemBarStyle.dark(BACKGROUND), SystemBarStyle.dark(BACKGROUND))
    super.onCreate(savedInstanceState)
    blockCapture(Choices.of(this).getBoolean(Choices.BLOCK_CAPTURE, true))
    window.decorView.setBackgroundColor(BACKGROUND)
    // The list of recent apps shows no messages.
    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) setRecentsScreenshotEnabled(false)
    // Status bar, camera hole and keyboard do not cover the app.
    ViewCompat.setOnApplyWindowInsetsListener(findViewById<View>(android.R.id.content)) { view, insets ->
      val i = insets.getInsets(
        WindowInsetsCompat.Type.systemBars() or WindowInsetsCompat.Type.displayCutout() or WindowInsetsCompat.Type.ime()
      )
      view.setPadding(i.left, i.top, i.right, i.bottom)
      WindowInsetsCompat.CONSUMED
    }
  }
}
