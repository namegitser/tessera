package io.tessera.securitymaster

import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.test.web.servlet.get
import org.springframework.test.web.servlet.setup.MockMvcBuilders
import org.springframework.web.context.WebApplicationContext

@SpringBootTest
class SecurityMasterApplicationTests(
    @Autowired private val context: WebApplicationContext,
) {
    @Test
    fun `context loads and health is UP`() {
        val mvc = MockMvcBuilders.webAppContextSetup(context).build()
        mvc.get("/actuator/health").andExpect {
            status { isOk() }
            jsonPath("$.status") { value("UP") }
        }
    }
}
