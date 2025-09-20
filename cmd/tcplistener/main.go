package main

import (
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strings"
)

func getLinesChannel(f io.ReadCloser) <-chan string {
	stringStream := make(chan string, 1)

	go func() {
		defer close(stringStream)

		currLineContent := ""

		for {
			data := make([]byte, 8)

			n, err := f.Read(data)
			if err != nil {
				// if error occurs and any data is left over from previous iteration in current line content send that to channel
				if currLineContent != "" {
					stringStream <- currLineContent
				}

				if errors.Is(err, io.EOF) {
					break
				}
				fmt.Println("error ", err)
				return
			}

			// turn the 8 bytes that were read into a string and split them with new line as a separator
			str := string(data[:n])
			parts := strings.Split(str, "\n")

			// send each part to the channel except last one because it might be incomplete
			for i := 0; i < len(parts)-1; i++ {
				stringStream <- fmt.Sprintf("%s%s", currLineContent, parts[i])
				currLineContent = ""
			}

			// add current line content so it gets processed in next iteration
			currLineContent += parts[len(parts)-1]
		}
	}()

	return stringStream
}

func main() {
	ln, err := net.Listen("tcp", ":42069")
	if err != nil {
		log.Fatal("error in listening connection ", err)
	}
	defer ln.Close()

	for {
		conn, err := ln.Accept()
		if err != nil {
			log.Fatal("error in connection ", err)
		}

		fmt.Println("connection has been accepted")

		go func(c net.Conn) {
			defer c.Close()

			for line := range getLinesChannel(c) {
				fmt.Printf("read: %s\n", line)
			}
			fmt.Println("connection has been closed")
		}(conn)
	}
}
