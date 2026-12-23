package web

import _ "embed"

//go:embed index.html
var Index []byte

//go:embed demo.js
var Script []byte

//go:embed demo.css
var CSS []byte
