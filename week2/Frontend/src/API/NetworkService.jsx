import axios from "axios";

const baseUrl = "http://localhost:8000"

const getAllSessions = () => {
    return axios.get(`${baseUrl}\\session`)
}

const createNewSession = () => {
    return axios.post(`${baseUrl}\\session`)
}

const getSession = (sessionId) => {
    return axios.get(`${baseUrl}\\session\\${sessionId}\\chat`)
}

const postToSession = ({sessionId, prompt}) => {
    return fetch(`${baseUrl}\\session\\${sessionId}\\chat`, {
        method: 'POST',
        headers: {
            'Content-Type': 'application/json',
        },
        body: JSON.stringify({message: prompt})
    })
}

const uploadFile = (file, onProgress = () => {}) => new Promise((resolve, reject) => {
    const filename = encodeURIComponent(file.name)
    const request = new XMLHttpRequest()

    request.open('POST', `${baseUrl}/uploads?filename=${filename}`)
    request.setRequestHeader('Content-Type', file.type || 'application/octet-stream')

    request.upload.addEventListener('progress', event => {
        if (event.lengthComputable) {
            onProgress(Math.round((event.loaded / event.total) * 100))
        }
    })

    request.addEventListener('load', () => {
        let body
        try {
            body = JSON.parse(request.responseText)
        } catch {
            reject(new Error(`Upload failed: invalid response (${request.status})`))
            return
        }

        if (request.status < 200 || request.status >= 300) {
            reject(new Error(body.detail || `Upload failed: ${request.status}`))
            return
        }

        resolve(body)
    })
    request.addEventListener('error', () => reject(new Error('Upload network error')))
    request.addEventListener('abort', () => reject(new Error('Upload was cancelled')))

    request.send(file)
})

const getUpload = async (fileId) => {
    const response = await fetch(`${baseUrl}/uploads/${fileId}`)
    const body = await response.json()
    if (!response.ok) {
        throw new Error(body.detail || `Could not get upload status: ${response.status}`)
    }
    return body
}

const attachFiles = async (sessionId, fileIds) => {
    return axios.post(`${baseUrl}/session/${sessionId}/files`, {
    file_ids: fileIds,
  })
}

export default {
    getAllSessions: getAllSessions,
    createNewSession: createNewSession,
    getSession: getSession,
    postToSession: postToSession,
    uploadFile: uploadFile,
    getUpload: getUpload,
    attachFiles: attachFiles
}