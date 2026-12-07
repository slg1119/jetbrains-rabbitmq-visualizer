package io.github.slg1119.rabbitmq.handlers

import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.domain.*
import io.github.slg1119.rabbitmq.service.*
import kotlinx.coroutines.CancellationException
import kotlinx.serialization.builtins.ListSerializer
import kotlinx.serialization.json.*

/**
 * Port of the handler half of ui/src/handlers/profiles.ts: rmq.profiles.list|save|saveDetected|delete|activate
 * and rmq.testProfile. Installs a ProfileConnectionSource as `service.connections` (keeping one a test
 * installed before). Passwords go in, never out: answers carry only `hasPassword`.
 */
object ProfileHandlers : HandlerGroup {
    override fun register(service: RabbitService) {
        val source = service.connections as? ProfileConnectionSource
            ?: ProfileConnectionSource(service.host, service.scope).also { service.connections = it }
        source.onChange = { service.pollSoon() }
        val host = service.host

        /** Polls now and waits for it; a poll in flight from before the change is followed by a fresh one. */
        suspend fun poll() { source.bump(); service.poll() }

        suspend fun current(): SnapshotProfile {
            val pc = source.loadProfileConnection()
            return snapshotProfile(pc.active.resolved, pc.config, pc.readOnly, pc.active.pinned, pc.active.detected?.profile)
        }

        suspend fun state(): JsonObject {
            val (profiles, activeId, pinned) = source.stored()
            val views = profiles.map { p ->
                val hasPassword = try { !host.secrets.get(passwordKey(p.id)).isNullOrEmpty() } catch (e: CancellationException) { throw e } catch (_: Exception) { false }
                JsonObject(RmqJson.encodeToJsonElement(Profile.serializer(), p).jsonObject + ("hasPassword" to JsonPrimitive(hasPassword)))
            }
            return buildJsonObject {
                put("profiles", JsonArray(views))
                put("activeId", activeId)
                put("pinned", pinned)
                put("current", RmqJson.encodeToJsonElement(SnapshotProfile.serializer(), current()))
            }
        }

        fun withId(state: JsonObject, id: String) = JsonObject(state + ("id" to JsonPrimitive(id)))

        suspend fun activate(id: String, pinned: Boolean) {
            host.storage.set(ACTIVE_PROFILE_KEY, JsonPrimitive(id))
            host.storage.set(PINNED_PROFILE_KEY, JsonPrimitive(pinned))
        }

        suspend fun storedPassword(id: String): String? {
            val d = source.detected()
            if (d != null && id == d.profile.id) return d.password.ifEmpty { null }
            return try { host.secrets.get(passwordKey(id)) } catch (e: CancellationException) { throw e } catch (_: Exception) { null }
        }

        /** A profile's target by id; Default is the settings. */
        suspend fun profileById(id: String, base: Config): Triple<String, String, String>? {
            val d = source.detected()
            if (d != null && id == d.profile.id) return Triple(d.profile.url, d.profile.username, d.profile.vhost)
            if (id == DEFAULT_PROFILE_ID) {
                fun s(key: String) = (host.settings.get(key) as? JsonPrimitive)?.takeIf { it.isString }?.content
                return Triple(s("url") ?: base.url, s("username") ?: base.username, s("vhost") ?: "")
            }
            return source.stored().profiles.find { it.id == id }?.let { Triple(it.url, it.username, it.vhost) }
        }

        fun string(v: JsonElement?): String? = (v as? JsonPrimitive)?.takeIf { it.isString }?.content

        service.registry.handle("rmq.profiles.list") { state() }

        service.registry.handle("rmq.profiles.save") { raw ->
            val input = raw as? JsonObject ?: throw failure("invalid_params", "Give the profile to save.")
            val password = input["password"]
            if (password != null && string(password) == null) throw failure("invalid_params", "password must be a string.")
            val (profiles, _, pinned) = source.stored()
            val profile = when (val checked = validateProfile(input, profiles)) {
                is ProfileValidation.Invalid -> throw failure("invalid_params", checked.error)
                is ProfileValidation.Valid -> checked.profile
            }
            val next = if (profiles.any { it.id == profile.id }) profiles.map { if (it.id == profile.id) profile else it } else profiles + profile
            host.storage.set(PROFILES_KEY, RmqJson.encodeToJsonElement(ListSerializer(Profile.serializer()), next))
            when (val pw = string(password)) {
                null -> {}
                "" -> host.secrets.delete(passwordKey(profile.id))
                else -> host.secrets.set(passwordKey(profile.id), pw)
            }
            if (input["activate"] == JsonPrimitive(true)) activate(profile.id, if (source.detected() != null) true else pinned)
            poll()
            withId(state(), profile.id)
        }

        service.registry.handle("rmq.profiles.saveDetected") { raw ->
            val found = source.detected() ?: throw failure("invalid_params", "No profile was detected from the focused workspace's .env files.")
            val input = raw as? JsonObject
            val (profiles) = source.stored()
            val given = string(input?.get("name"))?.trim()
            var name = if (!given.isNullOrEmpty()) given else found.profile.workspaceName
            if (input?.containsKey("name") != true) {
                var n = 2
                while (profiles.any { it.name.lowercase() == name.lowercase() }) name = "${found.profile.workspaceName} (${n++})"
            }
            val candidate = buildJsonObject {
                put("name", name); put("url", found.profile.url); put("username", found.profile.username)
                put("vhost", found.profile.vhost); put("readOnly", found.profile.readOnly)
            }
            val profile = when (val checked = validateProfile(candidate, profiles)) {
                is ProfileValidation.Invalid -> throw failure("invalid_params", checked.error)
                is ProfileValidation.Valid -> checked.profile
            }
            host.storage.set(PROFILES_KEY, RmqJson.encodeToJsonElement(ListSerializer(Profile.serializer()), profiles + profile))
            if (found.password.isNotEmpty()) host.secrets.set(passwordKey(profile.id), found.password)
            withId(state(), profile.id)
        }

        service.registry.handle("rmq.profiles.delete") { raw ->
            val idElement = (raw as? JsonObject)?.get("id")
            val id = string(idElement)
            val (profiles, activeId) = source.stored()
            if (id == null || profiles.none { it.id == id }) throw failure("invalid_params", "No saved profile \"${idElement?.let { string(it) ?: it.toString() } ?: "undefined"}\".")
            host.storage.set(PROFILES_KEY, RmqJson.encodeToJsonElement(ListSerializer(Profile.serializer()), profiles.filter { it.id != id }))
            runCatching { host.secrets.delete(passwordKey(id)) }
            runCatching { host.storage.delete(historyKey(id)); host.storage.delete(watchlistKey(id)) }
            if (activeId == id) host.storage.set(ACTIVE_PROFILE_KEY, JsonPrimitive(DEFAULT_PROFILE_ID))
            poll()
            state()
        }

        service.registry.handle("rmq.profiles.activate") { raw ->
            val input = raw as? JsonObject
            val id = string(input?.get("id")) ?: throw failure("invalid_params", "id must be a string.")
            val pinnedInput = input?.get("pinned")
            val pinnedGiven = (pinnedInput as? JsonPrimitive)?.takeIf { !it.isString }?.booleanOrNull
            if (pinnedInput != null && pinnedGiven == null) throw failure("invalid_params", "pinned must be a boolean.")
            val (profiles, _, pinned) = source.stored()
            val detected = source.detected()
            if (detected != null && id == detected.profile.id) host.storage.set(PINNED_PROFILE_KEY, JsonPrimitive(false))
            else if (id == DEFAULT_PROFILE_ID || profiles.any { it.id == id }) activate(id, pinnedGiven ?: (if (detected != null) true else pinned))
            else throw failure("invalid_params", "No profile \"$id\".")
            poll()
            state()
        }

        service.registry.handle("rmq.testProfile") { raw ->
            val input = raw as? JsonObject ?: throw failure("invalid_params", "Give a profile id or url/username.")
            val base = source.loadProfileConnection().config
            val target: Triple<String, String, String>
            var pw: String? = null
            if (input.containsKey("url")) {
                val url = string(input["url"])
                val username = string(input["username"])
                if (url == null || username == null) throw failure("invalid_params", "url and username must be strings.")
                target = Triple(url.trim(), username, string(input["vhost"]) ?: "")
                val given = string(input["password"])
                if (!given.isNullOrEmpty()) pw = given
                else string(input["id"])?.let { pw = storedPassword(it) }
            } else {
                val id = string(input["id"]) ?: throw failure("invalid_params", "id must be a string.")
                target = profileById(id, base) ?: throw failure("invalid_params", "No profile \"$id\".")
                pw = storedPassword(id)
            }
            val config = base.copy(url = target.first, username = target.second, vhost = target.third)
            val password = pw ?: if (config.username == "guest") "guest" else ""
            try {
                val info = service.client.getOverviewInfo(config, password) as? JsonObject
                buildJsonObject {
                    put("ok", true)
                    put("url", maskUrl(config.url))
                    put("cluster", string(info?.get("cluster_name")))
                    put("version", string(info?.get("rabbitmq_version")))
                }
            } catch (e: CancellationException) { throw e } catch (e: Exception) {
                buildJsonObject { put("ok", false); put("url", maskUrl(config.url)); put("error", e.message ?: e.toString()) }
            }
        }
    }
}
