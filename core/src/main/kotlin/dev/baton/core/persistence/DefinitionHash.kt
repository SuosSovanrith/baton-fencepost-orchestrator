package dev.baton.core.persistence

import java.security.MessageDigest
import java.util.HexFormat

/** The per-version hash: SHA-256 (lower-case hex) of the UTF-8 bytes of `DagDefinition.canonicalForm()`. */
internal object DefinitionHash {
    fun sha256Hex(canonicalForm: String): String =
        HexFormat.of().formatHex(
            MessageDigest.getInstance("SHA-256").digest(canonicalForm.toByteArray(Charsets.UTF_8)),
        )
}