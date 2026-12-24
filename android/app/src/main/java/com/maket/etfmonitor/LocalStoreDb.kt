package com.maket.etfmonitor

import android.content.ContentValues
import android.content.Context
import android.database.sqlite.SQLiteDatabase
import android.database.sqlite.SQLiteOpenHelper

/**
 * 本地持久化 SQLite 存储（自动留存指数历史、ETF 日线、份额记录、自选池与参数配置）
 */
class LocalStoreDb(context: Context) : SQLiteOpenHelper(context, DB_NAME, null, DB_VERSION) {

    override fun onConfigure(db: SQLiteDatabase) {
        super.onConfigure(db)
        db.enableWriteAheadLogging()
    }

    override fun onCreate(db: SQLiteDatabase) {
        db.execSQL(
            """
            CREATE TABLE IF NOT EXISTS kv_store (
                k TEXT PRIMARY KEY NOT NULL,
                v TEXT NOT NULL,
                updated_at INTEGER NOT NULL
            )
            """.trimIndent()
        )
    }

    override fun onUpgrade(db: SQLiteDatabase, oldVersion: Int, newVersion: Int) {
        onCreate(db)
    }

    fun get(key: String): String {
        val db = readableDatabase
        db.rawQuery("SELECT v FROM kv_store WHERE k = ?", arrayOf(key)).use { cursor ->
            return if (cursor.moveToFirst()) cursor.getString(0) else ""
        }
    }

    fun set(key: String, value: String) {
        val db = writableDatabase
        val cv = ContentValues().apply {
            put("k", key)
            put("v", value)
            put("updated_at", System.currentTimeMillis())
        }
        db.insertWithOnConflict("kv_store", null, cv, SQLiteDatabase.CONFLICT_REPLACE)
    }

    fun delete(key: String) {
        writableDatabase.delete("kv_store", "k = ?", arrayOf(key))
    }

    companion object {
        private const val DB_NAME = "etf_monitor_mobile.db"
        private const val DB_VERSION = 1
    }
}
