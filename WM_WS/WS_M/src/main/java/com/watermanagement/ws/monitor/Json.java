package com.watermanagement.ws.monitor;

import java.util.regex.*;

//JSON SENCILLO PARA LO QUE DEVUELVE EL REGISTRY: OBJETOS PLANOS CON TEXTOS ({"id": "WS-01", "ubicacion": "Parque Norte"})
//NO HACE FALTA NINGUNA LIBRERIA: LEER UN CAMPO ES UNA EXPRESION REGULAR Y ESCRIBIR UN OBJETO ES IR JUNTANDO TEXTO
//LA MISMA CLASE ESTA EN WM_Registry (SOLO CAMBIA LA LINEA package)
public class Json{

    //EL VALOR DE TEXTO DE UN CAMPO, O NULL SI NO ESTA
    //  "campo" : "valor"   (EL VALOR PUEDE LLEVAR COMILLAS ESCAPADAS: \")
    public static String campo(String json, String nombre){
        if(json == null){
            return null;
        }
        Pattern patron = Pattern.compile("\"" + Pattern.quote(nombre) + "\"\\s*:\\s*\"((?:[^\"\\\\]|\\\\.)*)\"");
        Matcher m = patron.matcher(json);
        if(!m.find()){
            return null;
        }
        return quitarEscapes(m.group(1));
    }

    //UN OBJETO JSON CON LOS PARES CLAVE, VALOR (UN VALOR NULL SE ESCRIBE COMO null)
    //  Json.objeto("id", "WS-01", "token", t)  ->  {"id":"WS-01","token":"..."}
    public static String objeto(String... pares){
        StringBuilder sb = new StringBuilder("{");
        for(int i = 0; i + 1 < pares.length; i += 2){
            if(i > 0){
                sb.append(",");
            }
            sb.append(texto(pares[i])).append(":").append(texto(pares[i + 1]));
        }
        return sb.append("}").toString();
    }

    //TEXTO JSON ENTRE COMILLAS, CON LAS COMILLAS, LAS BARRAS Y LOS CARACTERES DE CONTROL ESCAPADOS (null SIN COMILLAS)
    public static String texto(String s){
        if(s == null){
            return "null";
        }
        StringBuilder sb = new StringBuilder("\"");
        for(char c : s.toCharArray()){
            switch(c){
                case '"':  sb.append("\\\""); break;
                case '\\': sb.append("\\\\"); break;
                case '\n': sb.append("\\n");  break;
                case '\r': sb.append("\\r");  break;
                case '\t': sb.append("\\t");  break;
                default:
                    if(c < 0x20){
                        sb.append(String.format("\\u%04x", (int) c));
                    }else{
                        sb.append(c);
                    }
            }
        }
        return sb.append("\"").toString();
    }

    //DESHACE LOS ESCAPES DE UN TEXTO JSON: \" \\ \/ \n \r \t \\uXXXX
    public static String quitarEscapes(String s){
        StringBuilder sb = new StringBuilder();
        for(int i = 0; i < s.length(); i++){
            char c = s.charAt(i);
            if(c != '\\' || i + 1 >= s.length()){
                sb.append(c);
                continue;
            }
            char n = s.charAt(++i);
            switch(n){
                case 'n': sb.append('\n'); break;
                case 'r': sb.append('\r'); break;
                case 't': sb.append('\t'); break;
                case 'u':
                    if(i + 4 < s.length()){
                        sb.append((char) Integer.parseInt(s.substring(i + 1, i + 5), 16));
                        i += 4;
                    }
                break;
                default: sb.append(n);
            }
        }
        return sb.toString();
    }
}
