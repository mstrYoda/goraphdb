import React from 'react'
import ReactDOM from 'react-dom/client'
import Blog from './Blog'
import '../index.css'

const root = document.getElementById('root')!
ReactDOM.createRoot(root).render(
  <React.StrictMode>
    <Blog slug={root.dataset.post} />
  </React.StrictMode>,
)
