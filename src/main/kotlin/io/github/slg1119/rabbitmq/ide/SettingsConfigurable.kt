package io.github.slg1119.rabbitmq.ide

import com.intellij.openapi.options.Configurable
import com.intellij.openapi.components.service
import com.intellij.ui.dsl.builder.panel
import kotlinx.serialization.json.*
import kotlinx.coroutines.launch
import javax.swing.*

class SettingsConfigurable:Configurable{
    private val settings=service<RabbitSettings>()
    private val fields=linkedMapOf<String,JComponent>()
    private val password=JPasswordField()
    override fun getDisplayName()="RabbitMQ Visualizer"
    override fun createComponent():JComponent=panel{
        defaultSettings().forEach{(key,value)->
            row(key){
                if(value.jsonPrimitive.booleanOrNull!=null&&!value.jsonPrimitive.isString){
                    val cell=checkBox("");fields[key]=cell.component
                }else{val cell=textField();fields[key]=cell.component}
            }
        }
        row("Password"){cell(password)}
    }.also{reset()}
    private fun value(key:String,c:JComponent):JsonElement=when(c){
        is JCheckBox->JsonPrimitive(c.isSelected)
        is JTextField->if(defaultSettings()[key]?.jsonPrimitive?.isString==true)JsonPrimitive(c.text) else JsonPrimitive(c.text.toIntOrNull()?:defaultSettings().getValue(key).jsonPrimitive.int)
        else->JsonNull
    }
    override fun isModified()=password.password.isNotEmpty()||fields.any{(k,c)->value(k,c)!=settings.get(k)}
    override fun apply(){
        fields.forEach{(k,c)->settings.set(k,value(k,c))}
        val chars=password.password
        if(chars.isNotEmpty()){val app=RabbitApp.get();app.scope.launch{app.host.secrets.set("password",String(chars));chars.fill('\u0000');app.service.pollSoon()};password.text=""}
    }
    override fun reset(){fields.forEach{(k,c)->val v=settings.get(k)?.jsonPrimitive;when(c){is JCheckBox->c.isSelected=v?.booleanOrNull==true;is JTextField->c.text=v?.contentOrNull.orEmpty()}};password.text=""}
}
