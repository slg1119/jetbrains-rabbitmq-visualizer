package io.github.slg1119.rabbitmq.aws

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Test
import java.time.Instant

class SigV4Test {
    private val input = SignInput(
        "GET", "https://example.amazonaws.com/", emptyMap(), "", "us-east-1", "service",
        AwsCredentials("AKIDEXAMPLE", "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"),
        Instant.parse("2015-08-30T12:36:00Z"),
    )

    @Test
    fun getVanilla() {
        val headers = SigV4.sign(input.copy(headers = mapOf("Host" to "example.amazonaws.com", "X-Amz-Date" to "20150830T123600Z")))
        assertEquals(
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, " +
                "SignedHeaders=host;x-amz-date, Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31",
            headers["authorization"],
        )
        assertFalse("x-amz-content-sha256" in headers)
    }

    @Test
    fun iamListUsers() {
        assertEquals(
            "c4afb1cc5771d871763a393e44b703571b55cc28424d1a5e86da6ed3c154a4b9",
            SigV4.signingKey(input.credentials.secretAccessKey, "20150830", "us-east-1", "iam").toHexString(),
        )
        val headers = SigV4.sign(input.copy(
            url = "https://iam.amazonaws.com/?Action=ListUsers&Version=2010-05-08",
            service = "iam",
            headers = mapOf(
                "Host" to "iam.amazonaws.com",
                "Content-Type" to "application/x-www-form-urlencoded; charset=utf-8",
                "X-Amz-Date" to "20150830T123600Z",
            ),
        ))
        assertEquals(
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/iam/aws4_request, " +
                "SignedHeaders=content-type;host;x-amz-date, Signature=5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7",
            headers["authorization"],
        )
    }

    @Test
    fun sqsListQueues() {
        val token = "FQoGZXIvYXdzEXAMPLETOKEN"
        val headers = SigV4.sign(input.copy(
            method = "POST",
            url = "https://sqs.us-east-1.amazonaws.com/",
            service = "sqs",
            now = Instant.parse("2026-12-09T01:02:03Z"),
            credentials = input.credentials.copy(sessionToken = token),
            headers = mapOf(
                "Host" to "sqs.us-east-1.amazonaws.com",
                "Content-Type" to "application/x-amz-json-1.0",
                "X-Amz-Date" to "20261209T010203Z",
                "X-Amz-Target" to "AmazonSQS.ListQueues",
                "X-Amz-Security-Token" to token,
            ),
            body = """{"QueueNamePrefix":"orders"}""",
        ))
        assertEquals(
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20261209/us-east-1/sqs/aws4_request, " +
                "SignedHeaders=content-type;host;x-amz-date;x-amz-security-token;x-amz-target, " +
                "Signature=0bae48b534380db0a7d22c12dc8bca0809e14408eefd844b277498965df74d40",
            headers["authorization"],
        )
        assertEquals(token, headers["x-amz-security-token"])
    }

    @Test
    fun sortsQueryNamesAndRepeatedValues() {
        assertEquals(
            "dd8989ad10d82ea70aa7459f287d94a3f9b1395e5652d0d4bfc536b8fb4279f7",
            SigV4.sign(input.copy(url = input.url + "?b=2&a=1&a=0")).getValue("authorization").substringAfter("Signature="),
        )
    }

    @Test
    fun encodesSpacesInsidePathSegments() {
        assertEquals(
            "f4deef6500ad7828922a117dc2c51e2a62532aba3e426816da36714290952424",
            SigV4.sign(input.copy(url = input.url + "foo bar/")).getValue("authorization").substringAfter("Signature="),
        )
    }

    @Test
    fun fillsMissingHeadersAndCanonicalizesWhitespace() {
        val headers = SigV4.sign(input.copy(
            url = "https://iam.amazonaws.com/?Action=ListUsers&Version=2010-05-08",
            service = "iam",
            headers = mapOf("Content-Type" to " application/x-www-form-urlencoded;   charset=utf-8 "),
        ))
        assertEquals("iam.amazonaws.com", headers["host"])
        assertEquals("20150830T123600Z", headers["x-amz-date"])
        assertEquals(
            "5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7",
            headers.getValue("authorization").substringAfter("Signature="),
        )
    }
}
