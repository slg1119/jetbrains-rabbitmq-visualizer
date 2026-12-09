package io.github.slg1119.rabbitmq.aws

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

class AwsIniTest {
    @Test
    fun parsesAwsSectionsAndSkipsCommentsAndBlankLines() {
        val text = """
            # AWS configuration
            [default]
            region = us-east-1

            [profile dev]
            ; no spaces around the assignment
            sso_session=corp
            sso_account_id=123456789012

            [sso-session corp]
            sso_region = us-east-1
            sso_start_url = https://example.awsapps.com/start
        """.trimIndent()
        assertEquals(
            mapOf(
                "default" to mapOf("region" to "us-east-1"),
                "profile dev" to mapOf("sso_session" to "corp", "sso_account_id" to "123456789012"),
                "sso-session corp" to mapOf("sso_region" to "us-east-1", "sso_start_url" to "https://example.awsapps.com/start"),
            ),
            AwsIni.parse(text),
        )
    }

    @Test
    fun skipsNestedAssignmentsAndKeepsCommandValuesIntact() {
        val text = """
            [profile dev]
            s3 =
                max_concurrent_requests = 5
            credential_process = example --output='key=value#tag;'
            region = us-east-1
        """.trimIndent()
        assertEquals(
            mapOf("credential_process" to "example --output='key=value#tag;'", "region" to "us-east-1"),
            AwsIni.parse(text).getValue("profile dev").filterValues(String::isNotEmpty),
        )
    }
}
